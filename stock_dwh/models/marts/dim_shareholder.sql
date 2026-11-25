-- Loại cổ đông, IsForeign, IsStateOwned là HEURISTIC theo từ khóa trong tên, cần rà soát. Không phải phân loại chính thức.
-- Công ty Việt Nam (bắt đầu bằng ctcp/công ty/tổng công ty/tập đoàn/ngân hàng) không bị gắn cờ nước ngoài chỉ vì có từ "holdings".
with names as (
    select
        shareholder_name_norm,
        max(shareholder_name) as shareholder_name
    from {{ ref('stg_kbs_shareholders') }}
    group by shareholder_name_norm
),

flagged as (
    select
        shareholder_name_norm,
        shareholder_name,
        (shareholder_name_norm ~ '(^ubnd|ủy ban nhân dân|uỷ ban nhân dân|nhà nước|scic|kho bạc|^bộ |tổng công ty đầu tư và kinh doanh vốn)') as is_state_owned,
        (
            shareholder_name_norm ~ '(\m(limited|ltd|pte|llc|inc|gmbh|plc|fund|holdings|corporation|kabushiki|tsusho|sdn bhd)\M|\ma/s\M|\mag$|\ms\.a\M|\mb\.v\M|co\.,ltd)'
            and shareholder_name_norm !~ '^(ctcp|công ty|tổng công ty|tập đoàn|ngân hàng|tnhh)'
        ) as is_foreign,
        (shareholder_name_norm ~ '(^quỹ|\mfund\M)') as is_fund,
        (shareholder_name_norm ~ '(ctcp|công ty|tổng công ty|ngân hàng|tập đoàn|tnhh|\mcompany\M|\mlimited\M|\mcorp)') as is_org_kw
    from names
),

typed as (
    select *, (is_org_kw or is_foreign) as is_org from flagged
)

select
    {{ int_key('shareholder_name_norm') }}  as shareholder_key,
    shareholder_name,
    case
        when is_state_owned then 'Nhà nước'
        when is_fund        then 'Quỹ'
        when is_org         then 'Tổ chức'
        else 'Cá nhân/Khác'
    end                                      as shareholder_type,
    is_foreign,
    is_state_owned,
    date '2020-01-01'                        as valid_from,
    date '9999-12-31'                        as valid_to,
    true                                     as is_current
from typed

union all

select -1, 'UNKNOWN', 'UNKNOWN', false, false, date '2020-01-01', date '9999-12-31', true
