from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import json, time, logging, requests
from kbs_common import alert_on_failure
from kbs_common import get_pg_conn

logger = logging.getLogger(__name__)


def run(**context):
    HEADERS = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        )
    }
    exchanges = {
        "HOSE": "https://iboard-query.ssi.com.vn/stock/type/s/hose",
        "HNX": "https://iboard-query.ssi.com.vn/stock/type/s/hnx",
        "UPCOM": "https://iboard-query.ssi.com.vn/stock/type/s/upcom",
    }

    pg_conn = get_pg_conn()
    pg_cursor = pg_conn.cursor()
    total = 0

    for exchange_name, url in exchanges.items():
        try:
            resp = requests.get(url, headers=HEADERS, timeout=15)
            resp.raise_for_status()
            payload = resp.json()
            rows = payload.get("data", []) if isinstance(payload, dict) else payload
            for row in rows:
                pg_cursor.execute(
                    "INSERT INTO staging.ssi_iboard_raw (exchange_name, raw_data) VALUES (%s, %s)",
                    (exchange_name, json.dumps(row, ensure_ascii=False, default=str)),
                )
                total += 1
            pg_conn.commit()
            logger.info("SSI iBoard %s: +%d dòng", exchange_name, len(rows))
        except Exception as e:
            logger.error("SSI iBoard %s: LỖI - %s", exchange_name, e)
            pg_conn.rollback()
        time.sleep(0.3)

    pg_cursor.close()
    pg_conn.close()
    logger.info("Hoàn tất SSI iBoard: %d dòng.", total)


with DAG(
    dag_id="backfill_ssi_iboard",
    description="Backfill: snapshot giá realtime toàn thị trường từ SSI iBoard",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args={"owner": "duonghao", "on_failure_callback": alert_on_failure, "retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["ssi", "backfill"],
) as dag:
    PythonOperator(task_id="crawl_ssi_iboard", python_callable=run)
