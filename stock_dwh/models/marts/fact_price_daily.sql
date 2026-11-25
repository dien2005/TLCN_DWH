{{
    config(
        materialized='incremental',
        unique_key='price_daily_key',
        on_schema_change='fail'
    )
}}

with stg as (
    select * from {{ ref('stg_kbs_price_raw') }}

    {% if is_incremental() %}
        where _loaded_at > (select max(_loaded_at) from {{ this }})
    {% endif %}
),

dim_asset as (
    select asset_key, symbol from {{ ref('dim_asset') }}
),

dim_source as (
    select source_key, source_code from {{ ref('dim_source') }}
),

keyed as (
    select
        to_char(s.trade_date, 'YYYYMMDD')::int  as date_key,
        a.asset_key as asset_key,
        coalesce(ds.source_key, -1)             as source_key,
        s.open_price,
        s.high_price,
        s.low_price,
        s.close_price,
        s.volume,
        s.source_code,
        s._loaded_at
    from stg s
    join dim_asset a on a.symbol = s.symbol
    left join dim_source ds on lower(ds.source_code) = lower(s.source_code)
)

select
    (('x' || substr(md5(date_key::text || '|' || asset_key::text || '|' || source_key::text), 1, 15))::bit(60)::bigint)
                                                as price_daily_key,
    date_key,
    asset_key,
    source_key,
    open_price,
    high_price,
    low_price,
    close_price,
    volume,
    (upper(source_code) = 'DNSE')               as is_failover_day,
    1                                           as row_count,
    null::int                                   as action_type_key,
    null::numeric(10,2)                         as adjusted_close_price,
    null::numeric(6,4)                          as adjustment_ratio,
    null::numeric(10,2)                         as ceiling_price,
    null::numeric(10,2)                         as floor_price,
    null::boolean                               as is_ceiling_hit,
    null::boolean                               as is_floor_hit,
    _loaded_at
from keyed
