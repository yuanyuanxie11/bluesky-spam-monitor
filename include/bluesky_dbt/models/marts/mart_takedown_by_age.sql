-- How quickly are new accounts taken down? For each account-age bucket, the share of status
-- checks (one per account per bucket, the latest) that found the account taken down/suspended.
-- Takedowns are (almost always) permanent, so this reads as "share removed by this age".
-- Uses every check, from both the live runs and the backfill.
with checks as (
    select
        did,
        checked_at,
        hours_since_signup,
        is_moderated,
        case
            when hours_since_signup < 72 then floor(hours_since_signup / 6) * 6      -- 6-hour buckets for the first 3 days
            else 72 + floor((hours_since_signup - 72) / 24) * 24                       -- then daily
        end                                                       as age_bucket_start_hours
    from {{ ref('fct_status_checks') }}
    where account_state not in ('error', 'deleted', 'deactivated')
      and hours_since_signup >= 0
),
one_per_account as (
    select * from checks
    qualify row_number() over (partition by did, age_bucket_start_hours order by checked_at desc) = 1
)

select
    age_bucket_start_hours,
    age_bucket_start_hours / 24.0                                 as age_bucket_start_days,
    count(*)                                                      as accounts_checked,
    count_if(is_moderated)                                        as accounts_taken_down,
    div0(count_if(is_moderated), count(*))                        as pct_taken_down
from one_per_account
where age_bucket_start_hours < 24 * 10
group by age_bucket_start_hours
