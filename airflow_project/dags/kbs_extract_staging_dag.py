"""
DAG: kbs_extract_staging
Mục đích: Extract giá KBS (nguồn chính) cho TOÀN BỘ thị trường, failover sang DNSE khi KBS lỗi,
load vào staging.kbs_price_raw, log sự kiện failover vào staging.failover_events.
Chạy hàng ngày (@daily) để giữ dữ liệu luôn cập nhật cho toàn bộ mã, không chỉ tập mẫu.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator

from kbs_common import (
    get_pg_conn, call_kbs_with_retry, get_full_symbol_list,
    crawl_dnse_price, KBS_POOL, send_telegram, alert_on_failure,
)

# Ngưỡng tỷ lệ mã lỗi cả 2 nguồn để gắn nhãn CẢNH BÁO trong tin tóm tắt (chỉnh sau vài lần chạy thực tế)
FAIL_RATE_ALERT = 0.10

logger = logging.getLogger(__name__)


def check_kbs_health() -> bool:
    simulate_down = Variable.get("simulate_kbs_down", default_var="false").lower() == "true"
    if simulate_down:
        logger.warning("[HEALTH CHECK] Đang giả lập KBS DOWN (Airflow Variable simulate_kbs_down=true).")
        return False

    from vnstock.api.quote import Quote
    try:
        q = Quote(symbol="VNM", source="KBS")
        df = call_kbs_with_retry(q.history, start="2025-01-01", end="2025-01-10", interval="1D")
        healthy = df is not None and not df.empty
        logger.info("[HEALTH CHECK] KBS %s", "OK" if healthy else "trả về rỗng, coi như DOWN")
        return healthy
    except Exception as e:
        logger.warning("[HEALTH CHECK] KBS lỗi khi health check: %s", e)
        return False


def _log_failover_event(cursor, symbol, from_source, to_source, reason, run_id):
    cursor.execute(
        """
        INSERT INTO staging.failover_events
            (symbol, from_source, to_source, reason, dag_run_id)
        VALUES (%s, %s, %s, %s, %s);
        """,
        (symbol, from_source, to_source, reason, run_id),
    )


def extract_and_load_with_failover(**context):
    run_id = context["run_id"]
    end_date = datetime.now().strftime("%Y-%m-%d")
    start_date = (datetime.now() - timedelta(days=30)).strftime("%Y-%m-%d")

    from vnstock.api.quote import Quote

    symbols = get_full_symbol_list()
    kbs_is_healthy = check_kbs_health()
    if not kbs_is_healthy:
        send_telegram(
            "[CẢNH BÁO] KBS không phản hồi (health check thất bại)\n"
            "Pipeline tự động chuyển sang nguồn dự phòng DNSE.\n"
            f"Lần chạy: {run_id}"
        )

    pg_conn = get_pg_conn()
    pg_cursor = pg_conn.cursor()
    total_kbs, total_dnse, total_failed = 0, 0, 0

    for symbol in symbols:
        df, used_source = None, None

        if kbs_is_healthy:
            try:
                q = Quote(symbol=symbol, source="KBS")
                df = call_kbs_with_retry(q.history, start=start_date, end=end_date, interval="1D")
                if df is not None and not df.empty:
                    used_source = "KBS"
            except ValueError as e:
                logger.warning("KBS không nhận dạng được mã %s: %s — thử DNSE", symbol, e)
            except Exception as e:
                logger.warning("KBS lỗi không mong đợi cho mã %s: %s — thử DNSE", symbol, e)

        if df is None or df.empty:
            reason = "KBS health check failed" if not kbs_is_healthy else "KBS retry exhausted for this symbol"
            df = crawl_dnse_price(symbol, start_date, end_date)
            if df is not None and not df.empty:
                used_source = "DNSE"
                _log_failover_event(pg_cursor, symbol, "KBS", "DNSE", reason, run_id)
                pg_conn.commit()

        if df is not None and used_source is not None:
            for _, row in df.iterrows():
                pg_cursor.execute(
                    """
                    INSERT INTO staging.kbs_price_raw
                        (symbol, trade_date, open_price, high_price, low_price, close_price, volume, source)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (symbol, trade_date, source)
                    DO UPDATE SET
                        open_price = EXCLUDED.open_price, high_price = EXCLUDED.high_price,
                        low_price = EXCLUDED.low_price, close_price = EXCLUDED.close_price,
                        volume = EXCLUDED.volume, _loaded_at = now();
                    """,
                    (symbol, row["time"], row["open"], row["high"], row["low"], row["close"], int(row["volume"]), used_source),
                )
            pg_conn.commit()
            if used_source == "KBS":
                total_kbs += 1
            else:
                total_dnse += 1
        else:
            total_failed += 1
            logger.error("%s: cả KBS và DNSE đều lỗi, bỏ qua mã này.", symbol)

    pg_cursor.close()
    pg_conn.close()
    logger.info(
        "Hoàn tất: %d mã qua KBS, %d mã failover sang DNSE, %d mã lỗi cả 2 nguồn.",
        total_kbs, total_dnse, total_failed,
    )

    fail_rate = total_failed / len(symbols) if symbols else 0
    tag = "[CẢNH BÁO]" if (not kbs_is_healthy or fail_rate > FAIL_RATE_ALERT) else "[OK]"
    send_telegram(
        f"{tag} kbs_extract_staging hoàn tất\n"
        f"Tổng số mã: {len(symbols)}\n"
        f"Qua KBS: {total_kbs} | Failover DNSE: {total_dnse} | Lỗi cả 2 nguồn: {total_failed} ({fail_rate:.1%})\n"
        f"Lần chạy: {run_id}"
    )


default_args = {
    "owner": "duonghao",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": alert_on_failure,
}

with DAG(
    dag_id="kbs_extract_staging",
    description="Extract giá KBS (chính) full market, failover sang DNSE, load vào staging layer — chạy hàng ngày",
    default_args=default_args,
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,  # tránh xếp hàng nhiều lần chạy trùng vào pool KBS
    tags=["kbs", "dnse", "extract", "staging", "failover"],
) as dag:

    extract_load_task = PythonOperator(
        task_id="extract_and_load_with_failover",
        python_callable=extract_and_load_with_failover,
        pool=KBS_POOL,
    )
