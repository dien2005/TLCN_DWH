with source as (
    select * from {{ source('staging', 'price_forecast_raw') }}
),

cleaned as (
    select
        upper(trim(symbol))       as symbol,
        run_date,
        target_date,
        horizon_days,
        upper(trim(model_code))   as model_code,
        prev_close::numeric(18,2) as prev_close,
        predicted_close::numeric(18,2) as predicted_close,
        actual_close::numeric(18,2)    as actual_close,
        upper(trim(price_basis))  as price_basis,
        _loaded_at
    from source
)

select * from cleaned
