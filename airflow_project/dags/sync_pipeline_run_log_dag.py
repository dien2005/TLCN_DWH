"""
DAG: sync_pipeline_run_log
Mục đích: đồng bộ metadata task của Airflow (bảng task_instance) vào staging.pipeline_run_raw.
Chỉ lấy task đã kết thúc (success/failed/skipped/upstream_failed) trong 180 ngày gần nhất.
Upsert theo (dag_id, task_id, run_id, map_index). Không gọi KBS nên không cần pool.
try_number lưu từ TaskInstance._try_number (Airflow 2.10: số lần đã chạy của task đã kết thúc).
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.session import provide_session

from kbs_common import get_pg_conn, alert_on_failure

logger = logging.getLogger(__name__)

LOOKBACK_DAYS = 180
FINISHED_STATES = ("success", "failed", "skipped", "upstream_failed")


@provide_session
def sync_log(session=None, **context):
    from airflow.models import TaskInstance

    since = datetime.now(timezone.utc) - timedelta(days=LOOKBACK_DAYS)
    tis = (
        session.query(TaskInstance)
        .filter(TaskInstance.start_date.isnot(None))
        .filter(TaskInstance.start_date >= since)
        .filter(TaskInstance.state.in_(FINISHED_STATES))
        .all()
    )

    conn = get_pg_conn()
    cur = conn.cursor()
    n = 0
    for ti in tis:
        duration = ti.duration
        if duration is None and ti.start_date and ti.end_date:
            duration = (ti.end_date - ti.start_date).total_seconds()
        cur.execute(
            """
            INSERT INTO staging.pipeline_run_raw
                (dag_id, task_id, run_id, map_index, try_number, state,
                 start_date, end_date, duration_seconds)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (dag_id, task_id, run_id, map_index)
            DO UPDATE SET try_number = EXCLUDED.try_number,
                          state = EXCLUDED.state,
                          start_date = EXCLUDED.start_date,
                          end_date = EXCLUDED.end_date,
                          duration_seconds = EXCLUDED.duration_seconds,
                          _loaded_at = now();
            """,
            (ti.dag_id, ti.task_id, ti.run_id,
             ti.map_index if ti.map_index is not None else -1,
             ti._try_number, ti.state, ti.start_date, ti.end_date, duration),
        )
        n += 1
    conn.commit()
    cur.close()
    conn.close()
    logger.info("Đồng bộ %d task instance vào staging.pipeline_run_raw.", n)


with DAG(
    dag_id="sync_pipeline_run_log",
    description="Đồng bộ metadata task Airflow vào staging.pipeline_run_raw",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args={
        "owner": "duonghao",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": alert_on_failure,
    },
    tags=["metadata", "pipeline-log"],
) as dag:
    PythonOperator(task_id="sync_log", python_callable=sync_log)
