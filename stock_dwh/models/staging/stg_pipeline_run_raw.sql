-- Metadata chạy task của Airflow (do DAG sync_pipeline_run_log đồng bộ).
select dag_id, task_id, run_id, map_index, try_number, state,
       start_date, end_date, duration_seconds, _loaded_at
from {{ source('staging', 'pipeline_run_raw') }}
