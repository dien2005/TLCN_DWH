-- Lịch sử chỉ số KBS. Mỗi (index_code, trade_date) giữ bản nạp mới nhất.
with dedup as (
    select *, row_number() over (
        partition by index_code, trade_date order by _loaded_at desc
    ) as rn
    from {{ source('staging', 'kbs_index_raw') }}
    where trade_date is not null
)
select index_code, trade_date, open_value, high_value, low_value,
       close_value, volume, _loaded_at
from dedup where rn = 1
