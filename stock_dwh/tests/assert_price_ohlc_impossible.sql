-- Các trường hợp không thể xảy ra về giá/khối lượng: phải bằng 0 dòng.
select price_daily_key, date_key, asset_key, open_price, high_price, low_price, close_price, volume
from {{ ref('fact_price_daily') }}
where high_price < low_price
   or open_price  <= 0
   or close_price <= 0
   or volume < 0
