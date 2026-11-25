with source as (
    select * from {{ source('staging', 'anomaly_raw') }}
),

cleaned as (
    select
        upper(trim(symbol))      as symbol,
        trade_date,
        upper(trim(model_code))  as model_code,
        price_value::numeric(18,2)   as price_value,
        volume_value::numeric(18,0)  as volume_value,
        zscore_price::numeric(10,4)  as zscore_price,
        zscore_volume::numeric(10,4) as zscore_volume,
        is_anomaly_price,
        is_anomaly_volume,
        anomaly_score::numeric(10,4) as anomaly_score,
        _loaded_at
    from source
)

select * from cleaned
