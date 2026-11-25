-- Danh mục chỉ số tài chính, suy ra từ các nhãn có trong dữ liệu KBS.
-- Phân nhóm (category), đơn vị (unit) và cờ ngân hàng là QUY TẮC SUY DIỄN theo từ khóa trong nhãn, cần rà soát lại.
-- Cờ ngân hàng chỉ tính các giá trị KHÁC 0 (KBS có thể điền 0 cho chỉ số không áp dụng).
with items as (
    select item_label
    from {{ ref('stg_kbs_financial_ratio') }}
    where ratio_value is not null
    group by item_label
),

nonzero as (
    select r.item_label, r.symbol, a.industry_name
    from {{ ref('stg_kbs_financial_ratio') }} r
    left join {{ ref('dim_asset') }} a on a.symbol = r.symbol
    where r.ratio_value is not null and r.ratio_value <> 0
),

bank_share as (
    select
        item_label,
        count(distinct symbol) filter (where industry_name is not null) as n_symbols,
        count(distinct symbol) filter (
            where industry_name ilike '%ngân hàng%'
        )                                                                  as n_bank
    from nonzero
    group by item_label
),

classified as (
    select
        left(i.item_label, 100)                                 as item_code,
        i.item_label                                            as item_name,
        left(i.item_label, 30)                                  as item_name_short,
        case
            when lower(i.item_label) like '%tăng trưởng%'                                   then 'Tăng trưởng'
            when lower(i.item_label) ~ '(p/e|p/b|eps|bvps|beta|cổ tức|giá thị trường|giá trị sổ sách)' then 'Định giá'
            when lower(i.item_label) like '%nợ xấu%'                                        then 'Chất lượng tài sản'
            when lower(i.item_label) like '%dồn tích%'                                      then 'Chất lượng lợi nhuận'
            when lower(i.item_label) like '%(cir)%'                                         then 'Hiệu quả hoạt động'
            when lower(i.item_label) like '%dòng tiền%'                                     then 'Dòng tiền'
            when lower(i.item_label) like '%thanh toán%'                                    then 'Thanh khoản'
            when lower(i.item_label) ~ '(nợ|vốn huy động)'                                  then 'Đòn bẩy'
            when lower(i.item_label) ~ '(vòng quay|thời gian)'                              then 'Hiệu quả hoạt động'
            when lower(i.item_label) ~ '(chi phí|giá vốn)'                                  then 'Cơ cấu chi phí'
            when lower(i.item_label) ~ '(roe|roa|lãi|lợi nhuận|biên|tỷ suất)'              then 'Sinh lời'
            when lower(i.item_label) like '%tài sản%'                                       then 'Cơ cấu tài sản'
            else 'Khác'
        end                                                     as category,
        coalesce(b.n_symbols >= 3 and b.n_bank::numeric / b.n_symbols >= 0.9, false) as is_bank_specific,
        case
            when lower(i.item_label) like '%thời gian%'                                     then 'ngày'
            when lower(i.item_label) ~ '(vòng quay|p/e|p/b|beta|thanh toán)'                then 'lần'
            when lower(i.item_label) ~ '(eps|bvps|cps|giá trị sổ sách|trên mỗi cổ phần)'    then 'VND'
            else '%'
        end                                                     as unit
    from items i
    left join bank_share b on b.item_label = i.item_label
)

select
    {{ int_key('item_code') }}                                  as ratio_item_key,
    item_code::varchar(100)                                     as item_code,
    item_name::varchar(255)                                     as item_name,
    item_name_short::varchar(30)                                as item_name_short,
    category::varchar(30)                                       as category,
    is_bank_specific,
    unit::varchar(10)                                           as unit,
    (row_number() over (order by category, item_code))::int     as display_order
from classified
