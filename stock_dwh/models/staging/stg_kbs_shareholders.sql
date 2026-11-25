-- Cổ đông từ KBS. Chuẩn hóa tên (NFC, gộp khoảng trắng, chữ thường) để làm khóa.
-- update_date có thể không hợp lệ (vd 2062-09-08): giữ lại nhưng gắn cờ is_valid_update_date.
with src as (
    select
        symbol,
        normalize(trim(regexp_replace(raw_data->>'name', '\s+', ' ', 'g')), NFC)  as shareholder_name,
        case when raw_data->>'shares_owned' ~ '^-?[0-9]+(\.[0-9]+)?$'
             then (raw_data->>'shares_owned')::numeric end                          as shares_owned,
        case when raw_data->>'ownership_percentage' ~ '^-?[0-9]+(\.[0-9]+)?$'
             then (raw_data->>'ownership_percentage')::numeric end                  as ownership_pct_raw,
        nullif(raw_data->>'update_date', '')::timestamp::date                       as update_date,
        _loaded_at
    from {{ source('staging', 'kbs_shareholders_raw') }}
),

norm as (
    select
        *,
        lower(shareholder_name) as shareholder_name_norm,
        (update_date between date '2000-01-01' and current_date) as is_valid_update_date
    from src
    where shareholder_name is not null and shareholder_name <> ''
),

dedup as (
    select *,
           row_number() over (
               partition by symbol, shareholder_name_norm, update_date
               order by _loaded_at desc
           ) as rn
    from norm
)

select
    symbol, shareholder_name, shareholder_name_norm, shares_owned,
    ownership_pct_raw, update_date, is_valid_update_date, _loaded_at
from dedup
where rn = 1
