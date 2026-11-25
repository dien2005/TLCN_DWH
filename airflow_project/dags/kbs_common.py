"""
kbs_common.py — code dùng chung cho các DAG backfill (không chứa DAG object).
"""
import json
import time
import logging
from datetime import datetime, timedelta

import pandas as pd
import requests

from airflow.hooks.base import BaseHook

BACKFILL_YEARS = 3
KBS_MIN_INTERVAL_SEC = 3.2
KBS_MAX_RETRIES = 3
KBS_RATE_LIMIT_WAIT_SEC = 65
KBS_POOL = "kbs_api_pool"

DNSE_URL = "https://services.entrade.com.vn/chart-api/v2/ohlcs/stock"
DNSE_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Origin": "https://www.dnse.com.vn",
    "Referer": "https://www.dnse.com.vn/",
}

logger = logging.getLogger(__name__)
_last_kbs_call_ts = [0.0]


def get_pg_conn():
    import psycopg2
    conn = BaseHook.get_connection("dwh_postgres")
    return psycopg2.connect(
        f"postgresql://{conn.login}:{conn.password}@{conn.host}:{conn.port}/{conn.schema}"
    )


def kbs_throttle():
    elapsed = time.time() - _last_kbs_call_ts[0]
    if elapsed < KBS_MIN_INTERVAL_SEC:
        time.sleep(KBS_MIN_INTERVAL_SEC - elapsed)
    _last_kbs_call_ts[0] = time.time()


def call_kbs_with_retry(func, *args, **kwargs):
    for attempt in range(1, KBS_MAX_RETRIES + 1):
        kbs_throttle()
        try:
            return func(*args, **kwargs)
        except KeyboardInterrupt:
            raise
        except BaseException as e:
            msg = str(e).lower()
            is_rate_limit = "rate limit" in msg or "giới hạn" in msg
            if not is_rate_limit or attempt == KBS_MAX_RETRIES:
                logger.warning("KBS lỗi (lần %d/%d): %s", attempt, KBS_MAX_RETRIES, e)
                if attempt == KBS_MAX_RETRIES:
                    return None
                continue
            logger.info("Dính rate limit, chờ %ds rồi thử lại...", KBS_RATE_LIMIT_WAIT_SEC)
            time.sleep(KBS_RATE_LIMIT_WAIT_SEC)
    return None


def get_full_symbol_list() -> list[str]:
    from vnstock.api.listing import Listing
    df = Listing().symbols_by_exchange()
    return df["symbol"].dropna().unique().tolist()


def df_to_jsonb_rows(df: pd.DataFrame) -> list[dict]:
    df = df.loc[:, ~df.columns.duplicated()]
    df = df.where(pd.notnull(df), None)
    return df.to_dict(orient="records")


def crawl_dnse_price(symbol: str, start: str, end: str) -> pd.DataFrame | None:
    from_ts = int(pd.Timestamp(start).timestamp())
    to_ts = int(pd.Timestamp(end).timestamp())
    frames = []
    current_from = from_ts
    try:
        while True:
            resp = requests.get(
                DNSE_URL,
                params={"from": current_from, "to": to_ts, "symbol": symbol, "resolution": "1D"},
                headers=DNSE_HEADERS, timeout=15,
            )
            resp.raise_for_status()
            data = resp.json()
            if not data or "t" not in data or not data["t"]:
                break
            frames.append(pd.DataFrame({
                "time": pd.to_datetime(data["t"], unit="s"),
                "open": data["o"], "high": data["h"], "low": data["l"],
                "close": data["c"], "volume": data["v"],
            }))
            next_time = data.get("nextTime")
            if next_time and next_time > current_from:
                current_from = next_time
                time.sleep(0.3)
            else:
                break
        return pd.concat(frames, ignore_index=True) if frames else None
    except Exception as e:
        logger.error("DNSE %s lỗi: %s", symbol, e)
        return None


def send_telegram(text: str) -> bool:
    """Gửi tin nhắn Telegram. Không bao giờ làm hỏng task nếu gửi lỗi.
    Chỉ log tên loại lỗi (không log URL) để token không lọt vào log."""
    from airflow.models import Variable
    try:
        token = Variable.get("telegram_bot_token")
        chat_id = Variable.get("telegram_chat_id")
        resp = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": text},
            timeout=10,
        )
        resp.raise_for_status()
        return True
    except Exception as e:
        logger.warning("Gửi Telegram thất bại: %s", type(e).__name__)
        return False


def alert_on_failure(context):
    """Dùng làm on_failure_callback: báo Telegram khi một task thất bại."""
    ti = context["task_instance"]
    exc = context.get("exception")
    send_telegram(
        "[LỖI] Airflow task thất bại\n"
        f"DAG: {ti.dag_id}\n"
        f"Task: {ti.task_id}\n"
        f"Lần chạy: {context.get('run_id')}\n"
        f"Chi tiết: {str(exc)[:300]}"
    )
