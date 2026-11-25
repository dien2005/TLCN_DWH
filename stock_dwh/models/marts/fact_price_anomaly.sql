{{
  config(
    materialized = 'incremental',
    unique_key   = 'price_anomaly_key'
  )
}}

with anomaly as (
    select * from {{ ref('stg_anomaly_raw') }}
),

dim_asset as (
    select asset_key, symbol
    from {{ ref('dim_asset') }}
),

dim_date as (
    select date_key, date
    from {{ ref('dim_date') }}
),

dim_model as (
    select model_key, model_code
    from {{ ref('dim_model') }}
),

joined as (
    select
        {{ bigint_key("dd.date_key::text || '|' || da.asset_key::text || '|' || dm.model_key::text") }}
            as price_anomaly_key,
        dd.date_key,
        da.asset_key,
        dm.model_key,
        a.price_value,
        a.volume_value,
        a.zscore_price,
        a.zscore_volume,
        a.is_anomaly_price,
        a.is_anomaly_volume,
        a.anomaly_score,
        1 as row_count
    from anomaly a
    inner join dim_asset da on da.symbol = a.symbol
    inner join dim_date  dd on dd.date   = a.trade_date
    inner join dim_model dm on dm.model_code = a.model_code
    where a.model_code in ('MZSCORE_V1', 'MZSCORE_MKT_V1', 'ISOFOREST_V1')
)

select * from joined

{% if is_incremental() %}
  where price_anomaly_key not in (select price_anomaly_key from {{ this }})
{% endif %}
