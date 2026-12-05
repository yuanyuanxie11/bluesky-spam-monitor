-- Per account: what we observed over all status checks.
-- first_moderated_at is an UPPER bound on the takedown time (the first check that saw it);
-- last_active_before_moderation is a LOWER bound (the last check that still saw it active).
with checks as (
    select * from {{ ref('stg_bluesky__status_checks') }}
    where account_state <> 'error'
),

first_moderated as (
    select did, min(checked_at) as first_moderated_at
    from checks
    where is_moderated
    group by did
)

select
    c.did,
    min(c.checked_at)                                            as first_checked_at,
    max(c.checked_at)                                            as last_checked_at,
    count(*)                                                     as n_checks,
    max_by(c.account_state, c.checked_at)                        as latest_state,
    f.first_moderated_at,
    max(case when c.account_state = 'active'
              and (f.first_moderated_at is null or c.checked_at < f.first_moderated_at)
             then c.checked_at end)                              as last_active_before_moderation,
    min(case when c.account_state = 'deleted' then c.checked_at end)     as first_deleted_at,
    min(case when c.account_state = 'deactivated' then c.checked_at end) as first_deactivated_at
from checks c
left join first_moderated f on c.did = f.did
group by c.did, f.first_moderated_at
