with source as (
    select id, raw_data, _loaded_at
    from {{ source('staging', 'kbs_listing_raw') }}
    where list_type = 'symbols_by_exchange'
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
        raw_data ->> 'symbol'          as symbol,
        raw_data ->> 'type'            as instrument_type,
        raw_data ->> 'exchange'        as exchange,
        raw_data ->> 'organ_name'      as organ_name,
        raw_data ->> 'en_organ_name'   as en_organ_name,
        _loaded_at
    from dedup
    where rn = 1
)

select * from final
