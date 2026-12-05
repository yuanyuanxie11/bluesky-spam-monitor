-- One row per label shown on a profile snapshot (spam, bot, porn, ... or self-labels).
select
    p.did,
    p.checked_at,
    l.value:src::string                                    as label_source,
    l.value:val::string                                    as label_value,
    coalesce(l.value:neg::boolean, false)                  as is_negated,
    l.value:src::string = '{{ var("bluesky_moderation_did") }}' as is_bluesky_moderation,
    l.value:src::string = p.did                            as is_self_label
from {{ ref('stg_bluesky__profile_snapshots') }} p,
     lateral flatten(input => p.labels) l
