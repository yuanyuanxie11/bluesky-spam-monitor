-- One row per sampled account: sign-up facts, handle features, and moderation outcome.
with accounts as (
    select * from {{ ref('stg_bluesky__accounts') }}
),
history as (
    select * from {{ ref('int_account_status_history') }}
),
labels as (
    select * from {{ ref('int_account_moderation_labels') }}
),
profile as (
    select * from {{ ref('int_account_first_profile') }}
),

joined as (
    select
        a.did,
        a.handle,
        a.handle_name,
        a.pds_host,
        a.created_at,
        a.created_at::date                                         as created_date,
        length(a.handle_name)                                      as handle_length,
        regexp_count(a.handle_name, '[0-9]')                       as handle_digit_count,
        regexp_like(a.handle_name, '.*[0-9]{3,}$')                 as handle_ends_with_digits,
        p.has_display_name,
        p.has_description,
        p.has_avatar,
        h.first_checked_at,
        h.last_checked_at,
        coalesce(h.n_checks, 0)                                    as n_status_checks,
        coalesce(h.latest_state, 'unchecked')                      as latest_state,
        h.first_moderated_at,
        h.last_active_before_moderation,
        l.first_label_at,
        l.moderation_labels,
        h.first_moderated_at is not null                           as is_taken_down,
        l.first_label_at is not null                               as has_moderation_label,
        h.first_deleted_at is not null                             as is_deleted,
        case
            when h.first_moderated_at is null then l.first_label_at
            when l.first_label_at is null then h.first_moderated_at
            else least(h.first_moderated_at, l.first_label_at)
        end                                                        as flagged_at
    from accounts a
    left join history h on a.did = h.did
    left join labels  l on a.did = l.did
    left join profile p on a.did = p.did
),

bounds as (
    select
        *,
        flagged_at is not null                                         as is_flagged,
        -- the flag happened between the last check that saw the account clean (lower bound)
        -- and the first check that saw it flagged (upper bound)
        {{ hours_between('created_at', 'flagged_at') }}                as hours_to_flag_upper,
        case when flagged_at is not null
             then coalesce({{ hours_between('created_at', 'last_active_before_moderation') }}, 0)
        end                                                            as hours_to_flag_lower,
        {{ hours_between('created_at', 'first_checked_at') }}          as hours_at_first_check,
        {{ hours_between('created_at', 'last_checked_at') }}           as hours_observed
    from joined
)

select
    *,
    -- "live cohort": first seen within 24h of sign-up, so early behavior could be captured
    coalesce(hours_at_first_check <= 24, false)                         as is_live_cohort,
    -- the flag time is "known" when the two bounds are at most 6 hours apart
    coalesce(is_flagged and hours_to_flag_upper - hours_to_flag_lower <= 6, false) as is_flag_time_known,
    case when is_flagged and hours_to_flag_upper - hours_to_flag_lower <= 6
         then hours_to_flag_upper end                                  as hours_to_flag,
    -- the latest account age at which we know the account was still NOT flagged
    case when is_flagged then hours_to_flag_lower else hours_observed end as hours_known_unflagged,
    -- right-censoring: an account counts toward "flagged within N days" only if we looked at it
    -- before day N (first check by day N) and kept watching it through day N. Who is counted does
    -- not depend on the outcome, so the rate is not biased by accounts we only met later.
    coalesce(is_flagged and hours_to_flag_upper <= 24, false)          as flagged_within_1d,
    coalesce(is_flagged and hours_to_flag_upper <= 168, false)         as flagged_within_7d,
    coalesce(hours_at_first_check <= 24 and hours_observed >= 24, false)   as is_eligible_1d,
    coalesce(hours_at_first_check <= 168 and hours_observed >= 168, false) as is_eligible_7d
from bounds
