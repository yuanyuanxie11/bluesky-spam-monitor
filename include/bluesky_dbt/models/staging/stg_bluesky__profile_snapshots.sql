-- One row per profile snapshot, with the JSON unpacked into typed columns.
with source as (
    select did, checked_at, try_parse_json(raw_json) as j
    from {{ source('bluesky_raw', 'profile_snapshots') }}
)

select
    did,
    checked_at,
    j:handle::string                                       as handle_at_check,
    nullif(trim(j:displayName::string), '')                as display_name,
    nullif(trim(j:description::string), '')                as description,
    j:avatar is not null                                   as has_avatar,
    j:banner is not null                                   as has_banner,
    coalesce(j:followersCount::int, 0)                     as followers_count,
    coalesce(j:followsCount::int, 0)                       as follows_count,
    coalesce(j:postsCount::int, 0)                         as posts_count,
    coalesce(array_size(j:labels), 0)                      as n_labels,
    j:labels                                               as labels
from source
where j is not null
qualify row_number() over (partition by did, checked_at order by did) = 1
