-- Grain: 1 task x 1 lần chạy (x map_index). Nguồn: metadata Airflow.
-- source_key theo dag_id: chứa 'ssi' -> 3; bắt đầu 'kbs_' hoặc 'backfill_' -> 1; còn lại -1.
-- failover_triggered lấy từ staging.failover_events theo dag_run_id.
-- rows_processed, error_message, alert_sent = NULL (chưa thu thập).
with r as (
    select * from {{ ref('stg_pipeline_run_raw') }}
    where start_date is not null
),
fo as (
    select distinct dag_run_id from {{ source('staging', 'failover_events') }}
)
select
    {{ bigint_key("r.dag_id || '|' || r.task_id || '|' || r.run_id || '|' || r.map_index::text") }} as pipeline_run_log_key,
    d.date_key,
    case when r.dag_id like '%ssi%' then 3
         when r.dag_id like 'kbs\_%' or r.dag_id like 'backfill\_%' then 1
         else -1 end                           as source_key,
    -1                                         as model_key,
    r.dag_id,
    r.task_id,
    r.run_id                                   as dag_run_id,
    case when r.run_id like 'backfill%' or r.dag_id like 'backfill\_%' then 'BACKFILL'
         when r.run_id like 'scheduled%' then 'SCHEDULED'
         when r.run_id like 'manual%'    then 'MANUAL'
         else 'OTHER' end                      as load_type,
    r.start_date                               as start_time,
    r.end_date                                 as end_time,
    r.duration_seconds,
    r.state                                    as status,
    greatest(coalesce(r.try_number, 1) - 1, 0) as retry_count,
    (fo.dag_run_id is not null)                as failover_triggered,
    null::bigint                               as rows_processed,
    null::text                                 as error_message,
    null::boolean                              as alert_sent,
    1                                          as row_count
from r
join {{ ref('dim_date') }} d on d.date = (r.start_date at time zone 'Asia/Ho_Chi_Minh')::date
left join fo on fo.dag_run_id = r.run_id
