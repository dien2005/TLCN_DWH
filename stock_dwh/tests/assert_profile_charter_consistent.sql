{{ config(severity='warn') }}
-- Cảnh báo khi vốn điều lệ lệch > 5% so với số cổ phiếu lưu hành x mệnh giá.
select symbol, charter_capital, outstanding_shares, par_value
from {{ ref('stg_kbs_company_overview') }}
where charter_capital is not null and outstanding_shares > 0 and par_value > 0
  and abs(
        (case when charter_capital < 1e7 then charter_capital * 1e9 else charter_capital end)
        - outstanding_shares * par_value
      ) / (outstanding_shares * par_value) > 0.05
