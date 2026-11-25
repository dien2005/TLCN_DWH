{{
  config(
    materialized = 'incremental',
    unique_key   = 'price_forecast_key'
  )
}}

with forecast as (
    select * from {{ ref('stg_price_forecast_raw') }}
),

dim_asset as (
    select asset_key, symbol from {{ ref('dim_asset') }}
),

dim_date as (
    select date_key, date from {{ ref('dim_date') }}
),

dim_model as (
    select model_key, model_code from {{ ref('dim_model') }}
),

joined as (
    select
        {{ bigint_key("dr.date_key::text || '|' || dt.date_key::text || '|' || da.asset_key::text || '|' || dm.model_key::text") }}
            as price_forecast_key,
        dr.date_key        as run_date_key,
        dt.date_key        as target_date_key,
        da.asset_key,
        dm.model_key,
        f.horizon_days,
        f.predicted_close,
        -- Trend: dự báo tăng hay giảm so với giá trước đó
        case
            when f.predicted_close > f.prev_close then 'UP'
            when f.predicted_close < f.prev_close then 'DOWN'
            else 'FLAT'
        end::varchar(20) as predicted_trend,
        null::numeric     as confidence_level,
        null::numeric     as predicted_lower,
        null::numeric     as predicted_upper,
        f.actual_close,
        -- Sai số tuyệt đối
        abs(f.predicted_close - f.actual_close) as absolute_error,
        -- Sai số phần trăm
        case
            when f.actual_close > 0
            then round(100.0 * abs(f.predicted_close - f.actual_close) / f.actual_close, 4)
        end as percentage_error,
        -- Dự đoán hướng đúng không
        case
            when f.actual_close is null then null
            when f.predicted_close > f.prev_close and f.actual_close > f.prev_close then true
            when f.predicted_close < f.prev_close and f.actual_close < f.prev_close then true
            when f.predicted_close = f.prev_close and f.actual_close = f.prev_close then true
            else false
        end as is_trend_correct
    from forecast f
    inner join dim_asset da on da.symbol = f.symbol
    inner join dim_date  dr on dr.date   = f.run_date
    inner join dim_date  dt on dt.date   = f.target_date
    inner join dim_model dm on dm.model_code = f.model_code
    where f.model_code in ('NAIVE_V1', 'ARIMA_V1', 'LSTM_V1')
)

select * from joined

{% if is_incremental() %}
  where price_forecast_key not in (select price_forecast_key from {{ this }})
{% endif %}
