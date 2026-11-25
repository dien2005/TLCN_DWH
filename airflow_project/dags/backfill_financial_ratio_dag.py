from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from kbs_common import alert_on_failure
from kbs_common import get_pg_conn, call_kbs_with_retry, get_full_symbol_list, KBS_POOL
import json, logging

logger = logging.getLogger(__name__)


def run(**context):
    from vnstock.explorer.kbs.financial import Finance

    symbols = get_full_symbol_list()
    logger.info("Bắt đầu crawl financial ratio: %d mã.", len(symbols))

    pg_conn = get_pg_conn()
    pg_cursor = pg_conn.cursor()
    total = 0

    for i, symbol in enumerate(symbols):
        logger.info("[%d/%d] Đang xử lý: %s", i + 1, len(symbols), symbol)
        try:
            fin = Finance(symbol=symbol, period="quarter", show_log=False)

            for kind, period_type in (("quarter", 2), ("year", 1)):
                d = call_kbs_with_retry(
                    fin._fetch_financial_data,
                    report_type="CSTC", period_type=period_type,
                    page=1, page_size=8, show_log=False,
                )
                if not d or not d.get("Head"):
                    continue

                content = d.get("Content", {})
                seen_labels, seen_values = set(), {}
                for pos, h in enumerate(d["Head"], 1):
                    values = {
                        r["Name"]: r.get(f"Value{pos}")
                        for rows in content.values() for r in rows
                    }
                    if all(v is None for v in values.values()):
                        continue

                    label = f"{h['YearPeriod']}-{h['TermCode']}"
                    if label in seen_labels:
                        label = f"{label}#pos{pos}"
                    seen_labels.add(label)

                    fingerprint = json.dumps(values, sort_keys=True, default=str)
                    duplicate_of = seen_values.setdefault(fingerprint, label)
                    if duplicate_of == label:
                        duplicate_of = None

                    raw = {
                        "kind": kind,
                        "position": pos,
                        "head": {k: h.get(k) for k in
                                 ("ID", "YearPeriod", "TermCode", "PeriodEnd",
                                  "ReportDate", "AuditStatusID")},
                        "duplicate_of": duplicate_of,
                        "values": values,
                    }
                    pg_cursor.execute(
                        """
                        INSERT INTO staging.kbs_financial_ratio_raw (symbol, period, raw_data)
                        VALUES (%s, %s, %s)
                        ON CONFLICT (symbol, period) DO UPDATE
                            SET raw_data = EXCLUDED.raw_data, _loaded_at = now();
                        """,
                        (symbol, label, json.dumps(raw, ensure_ascii=False, default=str)),
                    )
                    total += 1
            pg_conn.commit()
            logger.info("%s: OK", symbol)
        except Exception as e:
            logger.error("Financial ratio %s: LỖI - %s", symbol, e)
            pg_conn.rollback()

    pg_cursor.close()
    pg_conn.close()
    logger.info("Hoàn tất financial ratio: %d dòng.", total)


with DAG(
    dag_id="backfill_financial_ratio",
    description="Backfill: chỉ số tài chính theo quý + năm, full market",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args={"owner": "duonghao", "on_failure_callback": alert_on_failure, "retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["kbs", "backfill"],
) as dag:
    PythonOperator(task_id="crawl_financial_ratio", python_callable=run, pool=KBS_POOL)
