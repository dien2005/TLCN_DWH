from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from kbs_common import alert_on_failure
from kbs_common import get_pg_conn, call_kbs_with_retry, get_full_symbol_list, df_to_jsonb_rows, KBS_POOL
import json, logging

logger = logging.getLogger(__name__)


def run(**context):
    from vnstock.explorer.kbs.company import Company

    symbols = get_full_symbol_list()
    logger.info("Bắt đầu crawl shareholders: %d mã.", len(symbols))

    pg_conn = get_pg_conn()
    pg_cursor = pg_conn.cursor()
    total = 0

    for i, symbol in enumerate(symbols):
        logger.info("[%d/%d] Đang xử lý: %s", i + 1, len(symbols), symbol)
        try:
            comp = Company(symbol=symbol, show_log=False)
            df = call_kbs_with_retry(comp.shareholders)
            if df is None or df.empty or "st" in df.columns:
                logger.warning("%s: Dữ liệu rỗng hoặc lỗi cột, bỏ qua.", symbol)
                continue
            rows = df_to_jsonb_rows(df)
            # Lưu TẤT CẢ cổ đông của mã (trước đây chỉ lưu rows[0]).
            for raw in rows:
                pg_cursor.execute(
                    """
                    INSERT INTO staging.kbs_shareholders_raw (symbol, raw_data)
                    VALUES (%s, %s)
                    ON CONFLICT (symbol, (raw_data->>'name'), (raw_data->>'update_date'))
                    DO UPDATE SET raw_data = EXCLUDED.raw_data, _loaded_at = now();
                    """,
                    (symbol, json.dumps(raw, ensure_ascii=False, default=str)),
                )
            pg_conn.commit()
            total += 1
            logger.info("%s: OK (%d cổ đông)", symbol, len(rows))
        except Exception as e:
            logger.error("Shareholders %s: LỖI - %s", symbol, e)
            pg_conn.rollback()

    pg_cursor.close()
    pg_conn.close()
    logger.info("Hoàn tất shareholders: %d mã.", total)


with DAG(
    dag_id="backfill_shareholders",
    description="Backfill: cơ cấu cổ đông (đầy đủ danh sách cổ đông), full market",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args={"owner": "duonghao", "on_failure_callback": alert_on_failure, "retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["kbs", "backfill"],
) as dag:
    PythonOperator(task_id="crawl_shareholders", python_callable=run, pool=KBS_POOL)
