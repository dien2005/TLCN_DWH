"""
DAG: anomaly_detection
Cham diem bat thuong gia/khoi luong cho toan bo co phieu bang 3 mo hinh (MZSCORE_V1, MZSCORE_MKT_V1, ISOFOREST_V1),
ghi vao staging.anomaly_raw (dbt se bien thanh marts.fact_price_anomaly).
Doc du lieu tu marts.fact_price_daily va marts.fact_market_index => can chay `dbt build` truoc de co du lieu moi.
Chay tay (schedule=None); tham so khi trigger:
  mode          incremental (mac dinh, chi cham lai vai ngay gan nhat) | backfill (toan bo lich su)
  symbols       danh sach ma cach nhau dau phay (de trong = tat ca co phieu), dung de chay thu
  rescore_days  so ngay cham lai truoc ngay moi nhat da co (mac dinh 7)
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

import anomaly_lib
from kbs_common import get_pg_conn, send_telegram, alert_on_failure

logger = logging.getLogger(__name__)


def run_detection(**context):
    p = context["params"]
    symbols = [s.strip().upper() for s in str(p.get("symbols") or "").split(",") if s.strip()] or None
    conn = get_pg_conn()
    try:
        stats = anomaly_lib.run(conn, mode=p["mode"], symbols=symbols, rescore_days=int(p["rescore_days"]))
    finally:
        conn.close()
    logger.info("Ket qua: %s", stats)
    send_telegram(
        f"[OK] anomaly_detection ({stats['mode']}) hoan tat\n"
        f"Ma: {stats['symbols']} | Dong ghi: {stats['rows']} | Phien moi nhat: {stats['max_date']}\n"
        f"Gan co gia: MZ {stats['flag_mz']} | MZ-so-voi-chi-so {stats['flag_mkt']} | IsolationForest {stats['flag_if']}\n"
        f"Lan chay: {context['run_id']}"
    )


default_args = {
    "owner": "duonghao",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": alert_on_failure,
}

with DAG(
    dag_id="anomaly_detection",
    description="Cham diem bat thuong gia/khoi luong 3 mo hinh cho toan bo co phieu, ghi staging.anomaly_raw",
    default_args=default_args,
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={
        "mode": Param("incremental", enum=["incremental", "backfill"]),
        "symbols": Param("", type="string"),
        "rescore_days": Param(7, type="integer", minimum=0, maximum=60),
    },
    tags=["anomaly", "modified-z-score", "isolation-forest"],
) as dag:

    PythonOperator(
        task_id="score_anomalies",
        python_callable=run_detection,
        execution_timeout=timedelta(hours=4),
    )
