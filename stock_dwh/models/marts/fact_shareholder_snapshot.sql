-- Grain: 1 mã x 1 cổ đông x 1 ngày cập nhật.
-- Loại dòng có update_date không hợp lệ (ngoài 2000-01-01..hôm nay).
-- ownership_pct chỉ nhận khi nằm trong 0..100, ngược lại NULL.
-- prior_shares_owned/shares_change: so với lần công bố liền trước của cùng (mã, cổ đông).
with s as (
    select * from {{ ref('stg_kbs_shareholders') }}
    where is_valid_update_date
),

lagged as (
    select
        s.*,
        lag(shares_owned) over (
            partition by symbol, shareholder_name_norm order by update_date
        )                                                        as prior_shares_owned,
        row_number() over (
            partition by symbol, shareholder_name_norm order by update_date
        )                                                        as rn_first
    from s
),

joined as (
    select
        l.*,
        d.date_key,
        coalesce(a.asset_key, -1)                                as asset_key,
        coalesce(sh.shareholder_key, -1)                         as shareholder_key
    from lagged l
    join {{ ref('dim_date') }} d on d.date = l.update_date
    left join {{ ref('dim_asset') }} a on a.symbol = l.symbol
    left join {{ ref('dim_shareholder') }} sh
           on sh.shareholder_key = {{ int_key('l.shareholder_name_norm') }}
)

select
    {{ bigint_key("asset_key::text || '|' || shareholder_key::text || '|' || date_key::text") }} as shareholder_snapshot_key,
    date_key                                                     as update_date_key,
    asset_key,
    shareholder_key,
    shares_owned,
    case when ownership_pct_raw between 0 and 100 then ownership_pct_raw end as ownership_pct,
    prior_shares_owned,
    shares_owned - prior_shares_owned                            as shares_change,
    (rn_first = 1)                                               as is_first_disclosure,
    1                                                            as row_count
from joined
