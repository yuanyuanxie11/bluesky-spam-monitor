-- Per account: the earliest profile snapshot we captured (what the account looked like when new).
select
    did,
    checked_at        as first_profile_at,
    display_name is not null as has_display_name,
    description is not null  as has_description,
    has_avatar,
    has_banner,
    followers_count,
    follows_count,
    posts_count
from {{ ref('stg_bluesky__profile_snapshots') }}
qualify row_number() over (partition by did order by checked_at) = 1
