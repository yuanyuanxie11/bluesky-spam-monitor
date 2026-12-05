-- One row per link domain posted by 2+ new accounts (supplementary: coordinated activity).
-- Campaigns often vary the wording but point to the same site, so domains catch what exact-text
-- matching misses. Big shared sites (YouTube, Instagram, ...) appear too: read with the flag share.
with posts as (
    select * from {{ ref('fct_posts') }} where link_domain is not null
)

select
    link_domain,
    count(distinct did)                                                   as n_accounts,
    count(*)                                                              as n_posts,
    count(distinct case when account_is_flagged then did end)             as n_flagged_accounts,
    div0(count(distinct case when account_is_flagged then did end), count(distinct did)) as pct_accounts_flagged,
    any_value(post_text)                                                  as example_text,
    min(created_at)                                                       as first_posted_at,
    max(created_at)                                                       as last_posted_at
from posts
group by link_domain
having count(distinct did) >= 2
