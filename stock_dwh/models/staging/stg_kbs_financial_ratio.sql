-- Mở (unpivot) JSON chỉ số tài chính: mỗi dòng = 1 mã x 1 kỳ x 1 chỉ số.
-- Loại các kỳ có hậu tố '#pos' (nhãn kỳ trùng do lỗi phía KBS, dữ liệu là bản lặp của kỳ mới nhất).
with src as (
    select
        symbol,
        period                                         as period_key,
        raw_data,
        _loaded_at,
        case when raw_data -> 'head' ->> 'ReportDate' ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}'
             then left(raw_data -> 'head' ->> 'ReportDate', 10)::date end   as report_date
    from {{ source('staging', 'kbs_financial_ratio_raw') }}
    where period ~ '^[0-9]{4}-(Q[1-4]|N)$'
),

unpivoted as (
    select
        s.symbol,
        s.period_key,
        s.report_date,
        s._loaded_at,
        regexp_replace(trim(kv.key), '\s+', ' ', 'g')   as item_label,
        {{ safe_numeric('kv.value') }}                  as ratio_value
    from src s
    cross join lateral jsonb_each_text(s.raw_data -> 'values') as kv
),

dedup as (
    select
        *,
        row_number() over (
            partition by symbol, period_key, item_label
            order by (ratio_value is not null) desc, _loaded_at desc
        ) as rn
    from unpivoted
    where item_label <> ''
)

select symbol, period_key, report_date, item_label, ratio_value, _loaded_at
from dedup
where rn = 1
