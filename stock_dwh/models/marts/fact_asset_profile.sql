{{
    config(
        materialized='incremental',
        unique_key='asset_profile_key',
        on_schema_change='fail'
    )
}}
-- Grain: 1 mã x 1 ngày nạp hồ sơ (as_of = ngày nạp company_overview theo giờ VN).
-- charter_capital: KBS tính bằng tỷ VND; nhân 1e9 để ra VND (nếu giá trị < 1e7).
-- market_cap = outstanding_shares x close KBS mới nhất (nghìn VND) x 1000.
-- free_float_pct, foreign_owned_pct, foreign_room_limit_pct = NULL (nguồn không tin cậy/không có).
-- foreign_room_remaining_pct = remainForeignQtty (SSI) / outstanding_shares x 100, chỉ nhận khi 0..100.
with c as (
    select
        o.*,
        (o._loaded_at at time zone 'Asia/Ho_Chi_Minh')::date as as_of_date
    from {{ ref('stg_kbs_company_overview') }} o
    {% if is_incremental() %}
    where (o._loaded_at at time zone 'Asia/Ho_Chi_Minh')::date >=
          (select to_date(max(as_of_date_key)::text, 'YYYYMMDD') from {{ this }})
    {% endif %}
),

last_close as (
    select distinct on (asset_key) asset_key, close_price
    from {{ ref('fact_price_daily') }}
    where close_price is not null
    order by asset_key, date_key desc
),

joined as (
    select
        c.*,
        d.date_key,
        coalesce(a.asset_key, -1)  as asset_key,
        lc.close_price,
        s.remain_foreign_qtty
    from c
    join {{ ref('dim_date') }} d on d.date = c.as_of_date
    left join {{ ref('dim_asset') }} a on a.symbol = c.symbol
    left join last_close lc on lc.asset_key = a.asset_key
    left join {{ ref('stg_ssi_iboard') }} s on s.symbol = c.symbol
)

select
    {{ bigint_key("asset_key::text || '|' || date_key::text") }}  as asset_profile_key,
    date_key                                                      as as_of_date_key,
    asset_key,
    case when charter_capital < 1e7 then charter_capital * 1e9 else charter_capital end as charter_capital,
    outstanding_shares,
    null::numeric                                                 as free_float_pct,
    outstanding_shares * close_price * 1000                       as market_cap,
    1                                                             as row_count,
    null::numeric                                                 as foreign_owned_pct,
    null::numeric                                                 as foreign_room_limit_pct,
    case when outstanding_shares > 0
          and remain_foreign_qtty / outstanding_shares * 100 between 0 and 100
         then round(remain_foreign_qtty / outstanding_shares * 100, 4) end as foreign_room_remaining_pct
from joined
