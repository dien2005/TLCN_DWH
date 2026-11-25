-- SSI iBoard: giá tính bằng VND (KBS là nghìn VND). Mỗi mã giữ bản nạp mới nhất.
with src as (
    select
        raw_data->>'stockSymbol'                                   as symbol,
        exchange_name,
        to_date(raw_data->>'tradingDate', 'YYYYMMDD')              as trading_date,
        (raw_data->>'refPrice')::numeric                           as ref_price,
        (raw_data->>'ceiling')::numeric                            as ceiling_price,
        (raw_data->>'floor')::numeric                              as floor_price,
        (raw_data->>'remainForeignQtty')::numeric                  as remain_foreign_qtty,
        (raw_data->>'parValue')::numeric                           as par_value,
        raw_data->>'tradingStatus'                                 as trading_status,
        _loaded_at
    from {{ source('staging', 'ssi_iboard_raw') }}
),
dedup as (
    select *, row_number() over (partition by symbol order by _loaded_at desc) as rn
    from src
    where symbol is not null
)
select symbol, exchange_name, trading_date, ref_price, ceiling_price, floor_price,
       remain_foreign_qtty, par_value, trading_status, _loaded_at
from dedup where rn = 1
