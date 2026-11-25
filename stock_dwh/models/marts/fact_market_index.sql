-- Grain: 1 chỉ số x 1 ngày giao dịch. total_value = NULL (nguồn không có).
-- change_percent so với phiên liền trước của cùng chỉ số.
with s as (
    select *,
           lag(close_value) over (partition by index_code order by trade_date) as prev_close
    from {{ ref('stg_kbs_index_raw') }}
)
select
    {{ bigint_key("i.index_key::text || '|' || d.date_key::text") }} as market_index_key,
    d.date_key,
    i.index_key,
    s.open_value,
    s.close_value,
    case when s.prev_close > 0
         then round((s.close_value - s.prev_close) / s.prev_close * 100, 4) end as change_percent,
    s.volume                                  as total_volume,
    null::numeric                             as total_value,
    1                                         as row_count
from s
join {{ ref('dim_date') }}  d on d.date = s.trade_date
join {{ ref('dim_index') }} i on i.index_code = s.index_code
