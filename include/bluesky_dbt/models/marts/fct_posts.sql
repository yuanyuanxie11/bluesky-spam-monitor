-- One row per captured post (grain: uri), linked to its account and its moderation outcome.
with posts as (
    select * from {{ ref('stg_bluesky__posts') }}
),
accounts as (
    select did, created_at as account_created_at, flagged_at, is_flagged
    from {{ ref('dim_accounts') }}
),
dupes as (
    select text_fingerprint, n_accounts from {{ ref('int_duplicate_text') }}
)

select
    p.uri,
    p.did,
    p.created_at,
    p.created_at::date                                              as created_date,
    {{ hours_between('a.account_created_at', 'p.created_at') }}    as hours_after_signup,
    p.post_text,
    p.lang,
    p.is_reply,
    p.has_link,
    p.link_domain,
    p.has_image,
    p.n_mentions,
    p.n_hashtags,
    p.text_fingerprint,
    coalesce(d.n_accounts, 1)                                       as n_accounts_same_text,
    coalesce(d.n_accounts, 1) >= {{ var('duplicate_text_min_accounts') }} as is_duplicate_text,
    a.is_flagged                                                    as account_is_flagged,
    a.flagged_at is null or p.created_at < a.flagged_at             as posted_before_flag
from posts p
join accounts a on p.did = a.did
left join dupes d on p.text_fingerprint = d.text_fingerprint
