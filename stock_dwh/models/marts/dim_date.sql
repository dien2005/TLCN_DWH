with dates as (
    select generate_series(
        '2010-01-01'::date,
        '2030-12-31'::date,
        '1 day'::interval
    )::date as date
),

final as (
    select
        to_char(date, 'YYYYMMDD')::int           as date_key,
        date,
        extract(dow from date)::int              as day_of_week,
        trim(to_char(date, 'Day'))               as day_name,
        extract(day from date)::int              as day_of_month,
        extract(doy from date)::int              as day_of_year,
        extract(week from date)::int             as week_of_year,
        trim(to_char(date, 'Month'))             as month_name,
        extract(month from date)::int            as month_of_year,
        extract(quarter from date)::int          as quarter,
        'Q' || extract(quarter from date)::int   as quarter_name,
        extract(year from date)::int             as year,
        extract(dow from date) not in (0, 6)     as is_weekday,
        extract(dow from date) not in (0, 6)     as is_trading_day,
        null::varchar(100)                       as vn_holiday_name
    from dates
)

select * from final
