-- Chạy tự động khi container dwh-db khởi tạo lần đầu (mount vào /docker-entrypoint-initdb.d/)
CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.kbs_price_raw (
    id            BIGSERIAL PRIMARY KEY,
    symbol        VARCHAR(20)     NOT NULL,
    trade_date    DATE            NOT NULL,
    open_price    NUMERIC(18,2),
    high_price    NUMERIC(18,2),
    low_price     NUMERIC(18,2),
    close_price   NUMERIC(18,2),
    volume        BIGINT,
    source        VARCHAR(20)     NOT NULL DEFAULT 'KBS',
    _loaded_at    TIMESTAMPTZ     NOT NULL DEFAULT now(),
    UNIQUE (symbol, trade_date, source)
);

CREATE INDEX IF NOT EXISTS idx_kbs_price_raw_symbol_date
    ON staging.kbs_price_raw (symbol, trade_date);


CREATE TABLE IF NOT EXISTS staging.failover_events (
    id           BIGSERIAL PRIMARY KEY,
    event_time   TIMESTAMPTZ NOT NULL DEFAULT now(),
    symbol       VARCHAR(20) NOT NULL,
    from_source  VARCHAR(20) NOT NULL,
    to_source    VARCHAR(20) NOT NULL,
    reason       TEXT,
    dag_run_id   VARCHAR(200)
);
CREATE TABLE IF NOT EXISTS staging.kbs_listing_raw (
    id          BIGSERIAL PRIMARY KEY,
    list_type   VARCHAR(50) NOT NULL,
    raw_data    JSONB NOT NULL,
    _loaded_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Thông tin công ty (snapshot, 1 bản mới nhất/mã)
CREATE TABLE IF NOT EXISTS staging.kbs_company_overview_raw (
    id          BIGSERIAL PRIMARY KEY,
    symbol      VARCHAR(20) NOT NULL,
    raw_data    JSONB NOT NULL,
    _loaded_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (symbol)
);

-- Cơ cấu cổ đông (snapshot, 1 bản mới nhất/mã)
CREATE TABLE IF NOT EXISTS staging.kbs_shareholders_raw (
    id          BIGSERIAL PRIMARY KEY,
    symbol      VARCHAR(20) NOT NULL,
    raw_data    JSONB NOT NULL,
    _loaded_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (symbol)
);

-- Chỉ số tài chính theo quý (nhiều kỳ/mã)
CREATE TABLE IF NOT EXISTS staging.kbs_financial_ratio_raw (
    id          BIGSERIAL PRIMARY KEY,
    symbol      VARCHAR(20) NOT NULL,
    period      VARCHAR(20) NOT NULL,
    raw_data    JSONB NOT NULL,
    _loaded_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (symbol, period)
);

-- Snapshot giá realtime toàn thị trường từ SSI (nguồn bổ trợ, crawl 1 lần)
CREATE TABLE IF NOT EXISTS staging.ssi_iboard_raw (
    id            BIGSERIAL PRIMARY KEY,
    exchange_name VARCHAR(20) NOT NULL,
    raw_data      JSONB NOT NULL,
    _loaded_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Chỉ số thị trường (VNINDEX, VN30, HNX...) từ KBS
CREATE TABLE IF NOT EXISTS staging.kbs_index_raw (
    id           BIGSERIAL PRIMARY KEY,
    index_code   VARCHAR(20)   NOT NULL,
    trade_date   DATE          NOT NULL,
    open_value   NUMERIC(18,4),
    high_value   NUMERIC(18,4),
    low_value    NUMERIC(18,4),
    close_value  NUMERIC(18,4),
    volume       BIGINT,
    _loaded_at   TIMESTAMPTZ   NOT NULL DEFAULT now(),
    UNIQUE (index_code, trade_date)
);

-- Metadata chạy pipeline từ Airflow task_instance
CREATE TABLE IF NOT EXISTS staging.pipeline_run_raw (
    id                BIGSERIAL PRIMARY KEY,
    dag_id            VARCHAR(200)  NOT NULL,
    task_id           VARCHAR(200)  NOT NULL,
    run_id            VARCHAR(200)  NOT NULL,
    map_index         INT           NOT NULL DEFAULT -1,
    try_number        INT,
    state             VARCHAR(50),
    start_date        TIMESTAMPTZ,
    end_date          TIMESTAMPTZ,
    duration_seconds  NUMERIC(12,3),
    _loaded_at        TIMESTAMPTZ   NOT NULL DEFAULT now(),
    UNIQUE (dag_id, task_id, run_id, map_index)
);

-- Kết quả phát hiện bất thường (3 mô hình)
CREATE TABLE IF NOT EXISTS staging.anomaly_raw (
    id                BIGSERIAL PRIMARY KEY,
    symbol            VARCHAR(20)   NOT NULL,
    trade_date        DATE          NOT NULL,
    model_code        VARCHAR(30)   NOT NULL,
    price_value       NUMERIC(18,2),
    volume_value      NUMERIC(18,0),
    zscore_price      NUMERIC(10,4),
    zscore_volume     NUMERIC(10,4),
    is_anomaly_price  BOOLEAN,
    is_anomaly_volume BOOLEAN,
    anomaly_score     NUMERIC(10,4),
    _loaded_at        TIMESTAMPTZ   NOT NULL DEFAULT now(),
    UNIQUE (symbol, trade_date, model_code)
);
