-- Grain: 1 mã x 1 kỳ x 1 chỉ số. Dùng table (không incremental) vì nguồn staging giữ đủ mọi kỳ.
-- Chỉ lấy các kỳ ĐÃ kết thúc (kỳ tương lai, ví dụ 2026-Q4, bị loại).
-- published_date_key: chỉ tin ReportDate khi nằm trong [ngày kết thúc kỳ, hôm nay].
-- Ngược lại (thiếu, trước khi kỳ kết thúc, hoặc ở tương lai) thay bằng ước tính:
-- cuối kỳ + 45 ngày (quý) / 90 ngày (năm), và đặt is_estimated_publish_date = true.
-- is_restated: nguồn không cung cấp thông tin điều chỉnh lại, để NULL (không biết).
with r as (
    select * from {{ ref('stg_kbs_financial_ratio') }}
    where ratio_value is not null
),

joined as (
    select
        r.period_key,
        r.report_date,
        p.period_end_date,
        p.quarter,
        coalesce(a.asset_key, -1)                               as asset_key,
        i.ratio_item_key,
        r.ratio_value,
        r._loaded_at
    from r
    join {{ ref('dim_period') }}     p on p.period_key = r.period_key
    join {{ ref('dim_ratio_item') }} i on i.item_code  = left(r.item_label, 100)
    left join {{ ref('dim_asset') }} a on a.symbol     = r.symbol
    where p.period_end_date < current_date
),

dated as (
    select
        *,
        (report_date is not null
         and report_date >= period_end_date
         and report_date <= current_date)                       as report_date_valid
    from joined
)

select
    {{ bigint_key("asset_key::text || '|' || period_key || '|' || ratio_item_key::text") }}  as financial_ratio_key,
    period_key::varchar(10)                                     as period_key,
    to_char(
        case when report_date_valid then report_date
             else period_end_date + case when quarter is null then 90 else 45 end end,
        'YYYYMMDD')::int                                        as published_date_key,
    asset_key,
    ratio_item_key,
    ratio_value::numeric(18,4)                                  as ratio_value,
    null::boolean                                               as is_restated,
    (not report_date_valid)                                     as is_estimated_publish_date,
    _loaded_at::date                                            as source_load_date,
    1                                                           as row_count
from dated
