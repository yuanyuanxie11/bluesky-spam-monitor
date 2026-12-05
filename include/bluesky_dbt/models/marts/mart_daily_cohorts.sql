-- One row per sign-up day: how many new accounts, and what share was flagged within 1 / 7 days
-- (only counting accounts old enough to be judged, see is_eligible_* in dim_accounts).
select
    d.date_day                                                         as signup_date,
    count(a.did)                                                       as new_accounts,
    count_if(a.is_eligible_1d)                                         as eligible_1d,
    count_if(a.is_eligible_1d and a.flagged_within_1d)                 as flagged_within_1d,
    div0(count_if(a.is_eligible_1d and a.flagged_within_1d), count_if(a.is_eligible_1d)) as pct_flagged_1d,
    count_if(a.is_eligible_7d)                                         as eligible_7d,
    count_if(a.is_eligible_7d and a.flagged_within_7d)                 as flagged_within_7d,
    div0(count_if(a.is_eligible_7d and a.flagged_within_7d), count_if(a.is_eligible_7d)) as pct_flagged_7d,
    count_if(a.is_taken_down)                                          as taken_down_so_far,
    count_if(a.is_deleted)                                             as deleted_so_far,
    div0(count_if(a.is_taken_down), count(a.did))                      as pct_taken_down_so_far
from {{ ref('dim_dates') }} d
left join {{ ref('dim_accounts') }} a on a.created_date = d.date_day
group by d.date_day
