-- Post texts (normalized) and how many different accounts posted them.
select
    text_fingerprint,
    any_value(post_text)                   as example_text,
    count(distinct did)                    as n_accounts,
    count(*)                               as n_posts,
    min(created_at)                        as first_posted_at,
    max(created_at)                        as last_posted_at
from {{ ref('stg_bluesky__posts') }}
where text_fingerprint is not null
group by text_fingerprint
