from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from kbs_common import alert_on_failure
from kbs_common import (
    get_pg_conn, call_kbs_with_retry, get_full_symbol_list,
    crawl_dnse_price, BACKFILL_YEARS, KBS_POOL,
)
import logging

logger = logging.getLogger(__name__)


def run(**context):
    from vnstock.api.quote import Quote
    symbols = get_full_symbol_list()
    end_date = datetime.now().strftime("%Y-%m-%d")
    start_date = (datetime.now() - timedelta(days=365 * BACKFILL_YEARS)).strftime("%Y-%m-%d")

    pg_conn = get_pg_conn()
    pg_cursor = pg_conn.cursor()
    total_kbs, total_dnse, total_failed = 0, 0, 0

    for symbol in symbols:
        df, used_source = None, None

        # Toàn bộ phần gọi KBS (kể cả khởi tạo Quote) được bọc try/except riêng cho từng mã.
        # Một số mã (trái phiếu, chứng quyền, công cụ phái sinh...) khiến vnstock raise ValueError
        # ngay khi khởi tạo Quote(), trước khi kịp gọi API -> nếu không bắt ở đây sẽ sập cả task.
        try:
            q = Quote(symbol=symbol, source="KBS")
            df = call_kbs_with_retry(q.history, start=start_date, end=end_date, interval="1D")
            if df is not None and not df.empty:
                used_source = "KBS"
        except Exception as e:
            logger.warning("Bỏ qua mã %s (lỗi KBS/Quote): %s", symbol, e)
            df = None

        if df is None or df.empty:
            try:
                df = crawl_dnse_price(symbol, start_date, end_date)
                if df is not None and not df.empty:
                    used_source = "DNSE"
            except Exception as e:
                logger.warning("Bỏ qua mã %s (lỗi DNSE): %s", symbol, e)
                df = None

        if df is not None and used_source is not None:
            for _, row in df.iterrows():
                pg_cursor.execute(
                    """
                    INSERT INTO staging.kbs_price_raw
                        (symbol, trade_date, open_price, high_price, low_price, close_price, volume, source)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (symbol, trade_date, source)
                    DO UPDATE SET close_price = EXCLUDED.close_price, _loaded_at = now();
                    """,
                    (symbol, row["time"], row["open"], row["high"], row["low"], row["close"], int(row["volume"]), used_source),
                )
            pg_conn.commit()
            total_kbs += used_source == "KBS"
            total_dnse += used_source == "DNSE"
        else:
            total_failed += 1

    pg_cursor.close()
    pg_conn.close()
    logger.info("Hoàn tất giá: %d KBS, %d DNSE, %d lỗi.", total_kbs, total_dnse, total_failed)


with DAG(
    dag_id="backfill_price",
    description="Backfill: giá OHLCV full market, 3 năm, KBS + failover DNSE",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args={"owner": "duonghao", "on_failure_callback": alert_on_failure, "retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["kbs", "dnse", "backfill"],
) as dag:
    PythonOperator(task_id="crawl_price", python_callable=run, pool=KBS_POOL)
