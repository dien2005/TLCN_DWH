"""Logic phat hien bat thuong dung chung cho DAG anomaly_detection (khong phu thuoc Airflow).

Ba mo hinh (khop bang dim_model), moi phien cua moi co phieu ghi toi da 3 dong vao staging.anomaly_raw:
  MZSCORE_V1      Modified Z-score tren loi suat log (gia) va log khoi luong, cua so 60 phien TRUOC.
  MZSCORE_MKT_V1  Modified Z-score tren loi suat VUOT TROI so voi chi so cua san (tach bat thuong toan thi truong).
  ISOFOREST_V1    Isolation Forest 3 dac trung (loi suat, lech khoi luong, bien do ngay), HUAN LUYEN TREN QUA KHU
                  (toi da 252 phien truoc phien duoc cham), huan luyen lai moi `refit_every` phien.
"""
from __future__ import annotations

import logging
from datetime import date, timedelta

import numpy as np
import pandas as pd
from psycopg2.extras import execute_values
from sklearn.ensemble import IsolationForest

log = logging.getLogger(__name__)

WINDOW, MIN_PERIODS, THRESHOLD = 60, 30, 3.5
IF_TRAIN_WINDOW, IF_MIN_TRAIN = 252, 100
N_ESTIMATORS, CONTAMINATION, RANDOM_STATE = 200, 0.01, 42
INDEX_OF_EXCHANGE = {"HOSE": "VNINDEX", "HNX": "HNXINDEX", "UPCOM": "UPCOMINDEX"}
MODEL_MZ, MODEL_IF, MODEL_MKT = "MZSCORE_V1", "ISOFOREST_V1", "MZSCORE_MKT_V1"
RAW_COLS = ["symbol", "trade_date", "model_code", "price_value", "volume_value", "zscore_price",
            "zscore_volume", "is_anomaly_price", "is_anomaly_volume", "anomaly_score"]

SQL_PRICES = """
select a.symbol, upper(a.exchange) as exchange, d.date as trade_date,
       f.high_price, f.low_price, f.close_price, f.volume
from marts.fact_price_daily f
join marts.dim_asset a on a.asset_key = f.asset_key
join marts.dim_date  d on d.date_key  = f.date_key
where a.instrument_type = 'stock' and f.source_key = 1
  and f.volume > 0 and f.close_price > 0 and d.date >= %(since)s
  {sym_filter}
order by a.symbol, d.date
"""

SQL_INDEX = """
select i.index_code, d.date as trade_date, m.close_value
from marts.fact_market_index m
join marts.dim_index i on i.index_key = m.index_key
join marts.dim_date  d on d.date_key  = m.date_key
where i.index_code in ('VNINDEX', 'HNXINDEX', 'UPCOMINDEX') and d.date >= %(since)s
order by 1, 2
"""


# ---------------------------------------------------------------- doc du lieu
def load_prices(conn, since, symbols=None):
    sql = SQL_PRICES.format(sym_filter="and a.symbol = any(%(symbols)s)" if symbols else "")
    cur = conn.cursor()
    cur.execute(sql, {"since": since, "symbols": list(symbols) if symbols else None})
    df = pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])
    for c in ["high_price", "low_price", "close_price", "volume"]:
        df[c] = df[c].astype(float)
    df["trade_date"] = pd.to_datetime(df["trade_date"])
    return df


def load_index(conn, since):
    cur = conn.cursor()
    cur.execute(SQL_INDEX, {"since": since})
    df = pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])
    df["close_value"] = df["close_value"].astype(float)
    df["trade_date"] = pd.to_datetime(df["trade_date"])
    return df.drop_duplicates(["index_code", "trade_date"], keep="last")


# ---------------------------------------------------------------- dac trung
def rolling_modz(s, w=WINDOW, minp=MIN_PERIODS):
    """Modified Z-score (Iglewicz & Hoaglin), cua so gom w quan sat LIEN TRUOC, khong gom diem hien tai."""
    a = s.to_numpy(dtype=float)
    out = np.full(len(a), np.nan)
    for i in range(minp, len(a)):
        if np.isnan(a[i]):
            continue
        win = a[max(0, i - w):i]
        win = win[~np.isnan(win)]
        if len(win) < minp:
            continue
        med = np.median(win)
        mad = np.median(np.abs(win - med))
        if mad > 0:
            out[i] = 0.6745 * (a[i] - med) / mad
        else:                                    # MAD = 0: dung do lech tuyet doi trung binh
            meanad = np.mean(np.abs(win - med))
            if meanad > 0:
                out[i] = (a[i] - med) / (1.253314 * meanad)
    return pd.Series(out, index=s.index)


def build_features(prices, index_df):
    df = prices.sort_values(["symbol", "trade_date"]).reset_index(drop=True)
    g = df.groupby("symbol")
    df["prev_date"] = g["trade_date"].shift(1)
    df["prev_close"] = g["close_price"].shift(1)
    df["r"] = np.log(df["close_price"] / df["prev_close"])
    df["lv"] = np.log(df["volume"])
    ok = (df["high_price"] >= df["low_price"]) & (df["low_price"] > 0)
    df["rng"] = np.where(ok, np.log(df["high_price"] / df["low_price"].where(ok, 1)), 0.0)
    df["vdev"] = df["lv"] - g["lv"].transform(
        lambda s: s.rolling(WINDOW, min_periods=MIN_PERIODS).median().shift(1))

    # Loi suat chi so cung khoang thoi gian voi loi suat co phieu (tu phien truoc cua chinh co phieu den phien nay)
    df["index_code"] = df["exchange"].map(INDEX_OF_EXCHANGE)
    idx = index_df.set_index(["index_code", "trade_date"])["close_value"]
    cur = idx.reindex(pd.MultiIndex.from_arrays([df["index_code"], df["trade_date"]])).to_numpy()
    prv = idx.reindex(pd.MultiIndex.from_arrays([df["index_code"], df["prev_date"]])).to_numpy()
    df["r_idx"] = np.log(cur / prv)
    df["r_ex"] = df["r"] - df["r_idx"]
    return df


# ---------------------------------------------------------------- cham diem
def _long(sub, mask, model, zp=None, zv=None, flag_p=None, flag_v=None, score=None):
    m = np.asarray(mask)
    n = int(m.sum())
    if n == 0:
        return None
    nul = np.full(n, None, dtype=object)
    return pd.DataFrame({
        "symbol": sub["symbol"].to_numpy()[m], "trade_date": sub["trade_date"].to_numpy()[m],
        "model_code": model, "price_value": sub["close_price"].to_numpy()[m],
        "volume_value": sub["volume"].to_numpy()[m],
        "zscore_price": zp[m] if zp is not None else nul,
        "zscore_volume": zv[m] if zv is not None else nul,
        "is_anomaly_price": flag_p[m].astype(object) if flag_p is not None else nul,
        "is_anomaly_volume": flag_v[m].astype(object) if flag_v is not None else nul,
        "anomaly_score": score[m] if score is not None else nul,
    })


def score_symbol(sub, score_from, refit_every):
    sub = sub.reset_index(drop=True)
    to_score = (sub["trade_date"] >= pd.Timestamp(score_from)).to_numpy()
    out = []

    z_r = rolling_modz(sub["r"]).to_numpy()
    z_v = rolling_modz(sub["lv"]).to_numpy()
    z_e = rolling_modz(sub["r_ex"]).to_numpy()

    def flag(z):                                  # NULL khi chua du du lieu de cham diem
        return np.where(np.isnan(z), None, np.abs(z) > THRESHOLD).astype(object)

    # 1) MZSCORE_V1
    has = to_score & (~np.isnan(z_r) | ~np.isnan(z_v))
    sc = np.fmax(np.abs(np.nan_to_num(z_r, nan=-1)), np.abs(np.nan_to_num(z_v, nan=-1)))
    out.append(_long(sub, has, MODEL_MZ, zp=z_r, zv=z_v, flag_p=flag(z_r), flag_v=flag(z_v), score=sc))

    # 2) MZSCORE_MKT_V1 (chi gia)
    has = to_score & ~np.isnan(z_e)
    out.append(_long(sub, has, MODEL_MKT, zp=z_e, flag_p=flag(z_e), score=np.abs(z_e)))

    # 3) ISOFOREST_V1: huan luyen tren QUA KHU, cham diem khoi `refit_every` phien tiep theo
    X = sub[["r", "vdev", "rng"]].to_numpy(float)
    valid = ~np.isnan(X).any(axis=1)
    valid_pos = np.flatnonzero(valid)
    score_pos = np.flatnonzero(to_score & valid)
    if_flag = np.zeros(len(sub), dtype=bool)
    iso = np.full(len(sub), np.nan)
    done = np.zeros(len(sub), dtype=bool)
    k = 0
    while k < len(score_pos):
        p0 = score_pos[k]
        block = score_pos[(score_pos >= p0) & (score_pos < p0 + refit_every)]
        train = valid_pos[valid_pos < p0][-IF_TRAIN_WINDOW:]
        if len(train) >= IF_MIN_TRAIN:
            model = IsolationForest(n_estimators=N_ESTIMATORS, contamination=CONTAMINATION,
                                    random_state=RANDOM_STATE).fit(X[train])
            if_flag[block] = model.predict(X[block]) == -1
            iso[block] = -model.score_samples(X[block])      # cang lon cang bat thuong
            done[block] = True
        k += len(block)
    out.append(_long(sub, done, MODEL_IF, flag_p=if_flag, score=iso))

    out = [o for o in out if o is not None]
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame(columns=RAW_COLS)


def compute_scores(prices, index_df, score_from, refit_every, on_progress=None):
    feats = build_features(prices, index_df)
    parts = []
    for i, (sym, sub) in enumerate(feats.groupby("symbol"), 1):
        parts.append(score_symbol(sub, score_from, refit_every))
        if on_progress and i % 100 == 0:
            on_progress(i)
    return pd.concat(parts, ignore_index=True)[RAW_COLS] if parts else pd.DataFrame(columns=RAW_COLS)


# ---------------------------------------------------------------- ghi DB
def _to_rows(df):
    d = df.copy()
    d["trade_date"] = pd.to_datetime(d["trade_date"]).dt.date
    for c, nd in [("price_value", 2), ("volume_value", 0), ("zscore_price", 4), ("zscore_volume", 4),
                  ("anomaly_score", 4)]:
        d[c] = pd.to_numeric(d[c], errors="coerce").round(nd)
    d = d.astype(object).where(d.notna(), None)
    return [tuple(r) for r in d[RAW_COLS].itertuples(index=False, name=None)]


UPSERT = """
insert into staging.anomaly_raw
    (symbol, trade_date, model_code, price_value, volume_value, zscore_price, zscore_volume,
     is_anomaly_price, is_anomaly_volume, anomaly_score)
values %s
on conflict (symbol, trade_date, model_code) do update set
    price_value = excluded.price_value, volume_value = excluded.volume_value,
    zscore_price = excluded.zscore_price, zscore_volume = excluded.zscore_volume,
    is_anomaly_price = excluded.is_anomaly_price, is_anomaly_volume = excluded.is_anomaly_volume,
    anomaly_score = excluded.anomaly_score, _loaded_at = now()
"""


def write_rows(conn, df, page_size=5000):
    rows = _to_rows(df)
    cur = conn.cursor()
    execute_values(cur, UPSERT, rows, page_size=page_size)
    conn.commit()
    return len(rows)


# ---------------------------------------------------------------- dieu phoi
def run(conn, mode="incremental", symbols=None, rescore_days=7, refit_every=None):
    """mode='backfill': cham diem toan bo lich su. mode='incremental': chi cham lai `rescore_days` ngay gan nhat
    (cac ngay moi + vai ngay truoc de bat dieu chinh gia muon)."""
    cur = conn.cursor()
    last = None
    if mode == "incremental":
        cur.execute("select max(trade_date) from staging.anomaly_raw where model_code = %s", (MODEL_MZ,))
        last = cur.fetchone()[0]
        if last is None:
            log.warning("Chua co du lieu trong staging.anomaly_raw, chuyen sang backfill.")
            mode = "backfill"
    if mode == "backfill":
        score_from, since = date(2000, 1, 1), date(2000, 1, 1)
        refit_every = refit_every or 63
    else:
        score_from = last - timedelta(days=rescore_days)
        since = score_from - timedelta(days=600)      # du ~340 phien cho cua so MZ + 252 phien huan luyen IF
        refit_every = refit_every or 21

    prices = load_prices(conn, since, symbols)
    index_df = load_index(conn, since if mode == "incremental" else date(2000, 1, 1))
    if prices.empty:
        raise RuntimeError("Khong doc duoc gia tu marts.fact_price_daily (da chay dbt chua?)")
    log.info("mode=%s | %d ma, %d phien | cham diem tu %s", mode, prices["symbol"].nunique(), len(prices), score_from)

    syms = sorted(prices["symbol"].unique())
    stats = {"mode": mode, "symbols": len(syms), "rows": 0, "flag_mz": 0, "flag_mkt": 0, "flag_if": 0,
             "max_date": None}
    for s in range(0, len(syms), 100):                  # ghi tung nhom 100 ma de khong giu het trong bo nho
        part = prices[prices["symbol"].isin(syms[s:s + 100])]
        res = compute_scores(part, index_df, score_from, refit_every)
        if res.empty:
            continue
        stats["rows"] += write_rows(conn, res)
        for code, key in [(MODEL_MZ, "flag_mz"), (MODEL_MKT, "flag_mkt"), (MODEL_IF, "flag_if")]:
            sel = res[res["model_code"] == code]["is_anomaly_price"]
            stats[key] += int((sel == True).sum())      # noqa: E712  (cot kieu object, co None)
        md = pd.to_datetime(res["trade_date"]).max().date()
        stats["max_date"] = md if stats["max_date"] is None else max(stats["max_date"], md)
        log.info("Da ghi %d/%d ma", min(s + 100, len(syms)), len(syms))
    return stats
