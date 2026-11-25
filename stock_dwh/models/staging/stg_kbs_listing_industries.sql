with source as (
    select id, raw_data, _loaded_at
    from {{ source('staging', 'kbs_listing_raw') }}
    where list_type = 'symbols_by_industries'
),

dedup as (
    select
        *,
        row_number() over (
            partition by raw_data ->> 'symbol'
            order by _loaded_at desc, id desc
        ) as rn
    from source
),

final as (
    select
        raw_data ->> 'symbol'                      as symbol,
        (raw_data ->> 'industry_code')::int        as industry_code,
        raw_data ->> 'industry_name'               as industry_name
    from dedup
    where rn = 1
)

select * from final
