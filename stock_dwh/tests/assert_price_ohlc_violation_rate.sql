-- Giám sát chất lượng: tỷ lệ dòng có giá đóng/mở nằm ngoài khoảng [thấp, cao]
-- hiện khoảng 0,26% (KBS điều chỉnh giá đóng theo sự kiện doanh nghiệp nhưng
-- không điều chỉnh giá mở/cao/thấp). Báo lỗi nếu vượt 1%.
with s as (
    select
        count(*) as total_rows,
        count(*) filter (
            where high_price < greatest(open_price, close_price)
               or low_price  > least(open_price, close_price)
        ) as bad_rows
    from {{ ref('fact_price_daily') }}
)
select total_rows, bad_rows, round(bad_rows::numeric / nullif(total_rows, 0), 4) as bad_rate
from s
where bad_rows::numeric / nullif(total_rows, 0) > 0.01
