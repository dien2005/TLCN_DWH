with symbols as (
    select * from {{ ref('stg_kbs_listing_symbols') }}
),

industries as (
    select * from {{ ref('stg_kbs_listing_industries') }}
),

overview as (
    select symbol, ceo_name, listing_date
    from {{ ref('stg_kbs_company_overview') }}
),

joined as (
    select
        (('x' || substr(md5(s.symbol), 1, 8))::bit(32)::bigint & 2147483647)::int as asset_key,
        s.symbol,
        s.organ_name,
        s.en_organ_name,
        s.exchange,
        s.instrument_type,
        i.industry_code::varchar                 as industry_code,
        i.industry_name,
        o.listing_date,
        o.ceo_name,
        date '2020-01-01'                        as valid_from,
        date '9999-12-31'                        as valid_to,
        true                                     as is_current
    from symbols s
    left join industries i on i.symbol = s.symbol
    left join overview   o on o.symbol = s.symbol
),

unknown_member as (
    select
        -1 as asset_key, 'UNKNOWN' as symbol, 'Không xác định' as organ_name,
        'Unknown' as en_organ_name, null as exchange, null as instrument_type,
        null as industry_code, null as industry_name, null::date as listing_date,
        null as ceo_name, date '2020-01-01' as valid_from,
        date '9999-12-31' as valid_to, true as is_current
)

select * from joined
union all
select * from unknown_member
