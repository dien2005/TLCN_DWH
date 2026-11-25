CREATE TABLE IF NOT EXISTS staging.kbs_index_raw (
    id          BIGSERIAL PRIMARY KEY,
    index_code  VARCHAR(20) NOT NULL,
    trade_date  DATE NOT NULL,
    open_value  NUMERIC(18,2),
    high_value  NUMERIC(18,2),
    low_value   NUMERIC(18,2),
    close_value NUMERIC(18,2),
    volume      BIGINT,
    _loaded_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (index_code, trade_date)
);

CREATE TABLE IF NOT EXISTS staging.pipeline_run_raw (
    id               BIGSERIAL PRIMARY KEY,
    dag_id           VARCHAR(250) NOT NULL,
    task_id          VARCHAR(250) NOT NULL,
    run_id           VARCHAR(250) NOT NULL,
    map_index        INT NOT NULL DEFAULT -1,
    try_number       INT,
    state            VARCHAR(20),
    start_date       TIMESTAMPTZ,
    end_date         TIMESTAMPTZ,
    duration_seconds NUMERIC,
    _loaded_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (dag_id, task_id, run_id, map_index)
);
