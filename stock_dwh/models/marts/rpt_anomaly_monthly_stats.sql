{{
  config(
    materialized = 'table'
  )
}}

with facts as (
    select
        f.date_key,
        f.asset_key,
        f.model_key,
        f.is_anomaly_price,
        f.is_anomaly_volume,
        f.anomaly_score,
        d.year * 100 + d.month_of_year  as year_month,
        d.year,
        d.month_of_year                 as month,
        m.model_code
    from {{ ref('fact_price_anomaly') }} f
    join {{ ref('dim_date') }}  d on d.date_key  = f.date_key
    join {{ ref('dim_model') }} m on m.model_key = f.model_key
),

monthly as (
    select
        year_month,
        year,
        month,
        model_code,
        count(*)                                                  as total_scores,
        count(*) filter (where is_anomaly_price = true)           as price_flags,
        count(*) filter (where is_anomaly_volume = true)          as volume_flags,
        count(*) filter (where is_anomaly_price = true
                           or  is_anomaly_volume = true)          as any_flag,
        round(100.0 * count(*) filter (where is_anomaly_price = true)
              / nullif(count(*), 0), 2)                           as pct_price_flag,
        round(avg(anomaly_score)::numeric, 4)                     as avg_score,
        round(max(anomaly_score)::numeric, 4)                     as max_score,
        count(distinct asset_key)                                 as unique_assets,
        count(distinct asset_key)
            filter (where is_anomaly_price = true)                as assets_with_flag
    from facts
    group by 1, 2, 3, 4
)

select * from monthly
order by year_month desc, model_code
