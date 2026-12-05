-- One row per observable live-cohort account per observation window (24h, 72h after sign-up):
-- the early-behavior features used by the Behavior and Risk ranking views.
-- Leakage guard: only posts made BEFORE the account was flagged count, and the window is
-- cut at the flag time ("exposure_hours"), so a takedown never leaks into its own features.
{%- set windows = var('feature_windows_hours') %}
with accounts as (
    -- live-cohort accounts that we observed (profile captured) while still unflagged;
    -- accounts already taken down at our first look have no pre-flag behavior to measure
    select a.*
    from {{ ref('dim_accounts') }} a
    join {{ ref('int_account_first_profile') }} fp on a.did = fp.did
    where a.is_live_cohort
      and (a.flagged_at is null or fp.first_profile_at < a.flagged_at)
),
windows as (
    {% for w in windows -%}
    select {{ w }} as window_hours {% if not loop.last %}union all{% endif %}
    {% endfor %}
),
posts as (
    select * from {{ ref('fct_posts') }} where posted_before_flag
),
profile as (
    select * from {{ ref('int_account_first_profile') }}
),

base as (
    select
        a.did,
        w.window_hours,
        a.created_at,
        a.flagged_at,
        greatest(1, least(w.window_hours, coalesce(a.hours_to_flag_lower, w.window_hours))) as exposure_hours
    from accounts a cross join windows w
),

post_stats as (
    select
        b.did,
        b.window_hours,
        count(p.uri)                                   as n_posts,
        count_if(p.has_link)                           as n_posts_with_link,
        count_if(p.n_mentions > 0)                     as n_posts_with_mention,
        count_if(p.is_reply)                           as n_replies,
        count_if(p.is_duplicate_text)                  as n_duplicate_text_posts,
        mode(p.lang)                                   as main_lang
    from base b
    left join posts p
      on p.did = b.did
     and p.hours_after_signup between 0 and b.window_hours
    group by b.did, b.window_hours
)

select
    b.did,
    b.window_hours,
    b.exposure_hours,
    s.n_posts,
    s.n_posts / b.exposure_hours                              as posts_per_hour,
    div0(s.n_posts_with_link, s.n_posts)                      as link_share,
    div0(s.n_posts_with_mention, s.n_posts)                   as mention_share,
    div0(s.n_replies, s.n_posts)                              as reply_share,
    div0(s.n_duplicate_text_posts, s.n_posts)                 as duplicate_text_share,
    s.main_lang,
    case when p.first_profile_at < coalesce(b.flagged_at, '9999-12-31') then p.followers_count end as followers_count,
    case when p.first_profile_at < coalesce(b.flagged_at, '9999-12-31') then p.follows_count end   as follows_count,
    case when p.first_profile_at < coalesce(b.flagged_at, '9999-12-31')
         then div0(p.followers_count, p.follows_count) end   as follower_following_ratio,
    p.has_display_name,
    p.has_description,
    p.has_avatar,
    a.handle_length,
    a.handle_digit_count,
    a.is_flagged,
    a.is_taken_down,
    a.has_moderation_label,
    a.flagged_within_7d,
    a.is_eligible_7d
from base b
join post_stats s on b.did = s.did and b.window_hours = s.window_hours
join accounts a on b.did = a.did
left join profile p on b.did = p.did
