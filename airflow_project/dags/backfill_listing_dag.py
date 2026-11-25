from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from kbs_common import alert_on_failure
from kbs_common import get_pg_conn, call_kbs_with_retry, df_to_jsonb_rows, KBS_POOL
import json, logging

logger = logging.getLogger(__name__)


def run(**context):
    from vnstock.api.listing import Listing
    lst = Listing()
    sources = {
        "symbols_by_exchange": lst.symbols_by_exchange,
        "symbols_by_industries": lst.symbols_by_industries,
        "supported_groups": lst.get_supported_groups,
    }
    pg_conn = get_pg_conn()
    pg_cursor = pg_conn.cursor()
    total = 0
    for list_type, func in sources.items():
        df = call_kbs_with_retry(func)
        if df is None or df.empty:
            continue
        for row in df_to_jsonb_rows(df):
            pg_cursor.execute(
                "INSERT INTO staging.kbs_listing_raw (list_type, raw_data) VALUES (%s, %s)",
                (list_type, json.dumps(row, ensure_ascii=False, default=str)),
            )
            total += 1
        pg_conn.commit()
    pg_cursor.close()
    pg_conn.close()
    logger.info("Hoàn tất listing: %d dòng.", total)


with DAG(
    dag_id="backfill_listing",
    description="Backfill: danh sách mã theo sàn/ngành/nhóm chỉ số",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args={"owner": "duonghao", "on_failure_callback": alert_on_failure, "retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["kbs", "backfill"],
) as dag:
    PythonOperator(task_id="crawl_listing", python_callable=run, pool=KBS_POOL)
