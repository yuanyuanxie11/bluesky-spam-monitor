-- One row per account per status check (grain: did x checked_at).
select
    s.did,
    s.checked_at,
    s.checked_at::date                                    as checked_date,
    s.account_state,
    s.is_moderated,
    {{ hours_between('a.created_at', 's.checked_at') }}  as hours_since_signup
from {{ ref('stg_bluesky__status_checks') }} s
join {{ ref('stg_bluesky__accounts') }} a on s.did = a.did
