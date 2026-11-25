with source as (
    select * from {{ source('staging', 'kbs_price_raw') }}
),
renamed as (
    select
        symbol,
        trade_date,
        open_price,
        high_price,
        low_price,
        close_price,
        volume,
        source          as source_code,
        _loaded_at
    from source
    where trade_date is not null
      and close_price > 0
)
select * from renamed
