"""
DAG: kbs_index
Mục đích: nạp lịch sử 6 chỉ số thị trường từ KBS vào staging.kbs_index_raw.
Upsert theo (index_code, trade_date). Dùng pool kbs_api_pool để không chạy song song với DAG gọi KBS khác.
Chạy thủ công (schedule=None). Tham số start_date (mặc định 2010-01-01) có thể đổi khi trigger.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator

from kbs_common import get_pg_conn, call_kbs_with_retry, KBS_POOL, alert_on_failure

logger = logging.getLogger(__name__)

INDEX_CODES = ["VNINDEX", "HNXINDEX", "UPCOMINDEX", "VN30", "HNX30", "VN100"]


def _num(v):
    return None if v is None or pd.isna(v) else float(v)


def load_indices(**context):
    from vnstock.api.quote import Quote

    params = context.get("params") or {}
    start_date = params.get("start_date", "2010-01-01")
    end_date = datetime.now().strftime("%Y-%m-%d")

    conn = get_pg_conn()
    cur = conn.cursor()
    failed = []

    for code in INDEX_CODES:
        try:
            q = Quote(symbol=code, source="KBS")
            df = call_kbs_with_retry(q.history, start=start_date, end=end_date, interval="1D")
        except Exception as e:
            logger.warning("Chỉ số %s lỗi khi gọi KBS: %s", code, e)
            df = None

        if df is None or df.empty:
            logger.warning("Chỉ số %s: không có dữ liệu.", code)
            failed.append(code)
            continue

        n = 0
        for _, row in df.iterrows():
            trade_date = pd.Timestamp(row["time"]).date()
            vol = row.get("volume")
            cur.execute(
                """
                INSERT INTO staging.kbs_index_raw
                    (index_code, trade_date, open_value, high_value, low_value, close_value, volume)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (index_code, trade_date)
                DO UPDATE SET open_value = EXCLUDED.open_value,
                              high_value = EXCLUDED.high_value,
                              low_value = EXCLUDED.low_value,
                              close_value = EXCLUDED.close_value,
                              volume = EXCLUDED.volume,
                              _loaded_at = now();
                """,
                (code, trade_date, _num(row.get("open")), _num(row.get("high")),
                 _num(row.get("low")), _num(row.get("close")),
                 None if vol is None or pd.isna(vol) else int(vol)),
            )
            n += 1
        conn.commit()
        logger.info("Chỉ số %s: nạp %d dòng (%s -> %s).", code, n,
                    pd.Timestamp(df["time"].min()).date(), pd.Timestamp(df["time"].max()).date())

    cur.close()
    conn.close()
    if len(failed) == len(INDEX_CODES):
        raise RuntimeError("Không nạp được chỉ số nào: " + ", ".join(failed))
    if failed:
        logger.warning("Chỉ số không có dữ liệu: %s", ", ".join(failed))


with DAG(
    dag_id="kbs_index",
    description="Nạp lịch sử 6 chỉ số thị trường từ KBS vào staging.kbs_index_raw",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    params={"start_date": "2010-01-01"},
    default_args={
        "owner": "duonghao",
        "retries": 1,
        "retry_delay": timedelta(minutes=10),
        "on_failure_callback": alert_on_failure,
    },
    tags=["kbs", "index"],
) as dag:
    PythonOperator(task_id="load_indices", python_callable=load_indices, pool=KBS_POOL)
