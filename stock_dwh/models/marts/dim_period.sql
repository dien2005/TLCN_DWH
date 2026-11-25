-- Kỳ báo cáo tài chính: khóa dạng '2025-Q4' (quý) và '2025-N' (cả năm), khớp nhãn kỳ của KBS.
-- Ngày bắt đầu/kết thúc tính từ chính khóa (trường PeriodEnd của KBS không đáng tin).
with years as (
    select generate_series(2015, 2030) as y
),

quarters as (
    select
        (y || '-Q' || n)::varchar(10)                                   as period_key,
        y                                                               as year,
        n                                                               as quarter,
        ('Quý ' || n || '/' || y)::varchar(20)                          as quarter_label,
        make_date(y, (n - 1) * 3 + 1, 1)                                as period_start_date,
        (make_date(y, n * 3, 1) + interval '1 month - 1 day')::date     as period_end_date,
        ('FY' || y)::varchar(10)                                        as fiscal_year_label
    from years
    cross join generate_series(1, 4) as n
),

annual as (
    select
        (y || '-N')::varchar(10)            as period_key,
        y                                   as year,
        null::int                           as quarter,
        ('Năm ' || y)::varchar(20)          as quarter_label,
        make_date(y, 1, 1)                  as period_start_date,
        make_date(y, 12, 31)                as period_end_date,
        ('FY' || y)::varchar(10)            as fiscal_year_label
    from years
)

select * from quarters
union all
select * from annual
