-- One row per post text that several new accounts posted (supplementary: coordinated activity).
with posts as (
    select * from {{ ref('fct_posts') }} where text_fingerprint is not null
)

select
    d.text_fingerprint,
    d.example_text,
    d.n_accounts,
    d.n_posts,
    count(distinct case when p.account_is_flagged then p.did end)          as n_flagged_accounts,
    div0(count(distinct case when p.account_is_flagged then p.did end), d.n_accounts) as pct_accounts_flagged,
    d.first_posted_at,
    d.last_posted_at,
    {{ hours_between('d.first_posted_at', 'd.last_posted_at') }}         as hours_active
from {{ ref('int_duplicate_text') }} d
join posts p on p.text_fingerprint = d.text_fingerprint
where d.n_accounts >= 2
group by all
