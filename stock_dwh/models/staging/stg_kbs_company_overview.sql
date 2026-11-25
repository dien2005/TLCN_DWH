with source as (
    select symbol, raw_data, _loaded_at
    from {{ source('staging', 'kbs_company_overview_raw') }}
),

renamed as (
    select
        symbol,
        raw_data ->> 'exchange'                                   as exchange,
        raw_data ->> 'company_type'                               as company_type,
        raw_data ->> 'address'                                    as address,
        raw_data ->> 'phone'                                      as phone,
        raw_data ->> 'fax'                                        as fax,
        raw_data ->> 'email'                                      as email,
        raw_data ->> 'website'                                    as website,
        raw_data ->> 'business_code'                              as business_code,
        nullif(trim(raw_data ->> 'tax_id'), '')                   as tax_id,
        (raw_data ->> 'charter_capital')::numeric                 as charter_capital,
        case when raw_data ->> 'founded_date' ~ '^\d{2}/\d{2}/\d{4}$'
             then to_date(raw_data ->> 'founded_date', 'DD/MM/YYYY') end   as founded_date,
        case when raw_data ->> 'listing_date' ~ '^\d{2}/\d{2}/\d{4}$'
             then to_date(raw_data ->> 'listing_date', 'DD/MM/YYYY') end   as listing_date,
        (raw_data ->> 'listing_price')::numeric                   as listing_price,
        (raw_data ->> 'listed_volume')::numeric                   as listed_volume,
        (raw_data ->> 'par_value')::numeric                       as par_value,
        (raw_data ->> 'outstanding_shares')::numeric::bigint      as outstanding_shares,
        (raw_data ->> 'number_of_employees')::numeric::int        as number_of_employees,
        (raw_data ->> 'free_float')::numeric                      as free_float,
        (raw_data ->> 'free_float_percentage')::numeric           as free_float_percentage,
        raw_data ->> 'ceo_name'                                   as ceo_name,
        raw_data ->> 'ceo_position'                               as ceo_position,
        raw_data ->> 'auditor'                                    as auditor,
        _loaded_at
    from source
)

select * from renamed
