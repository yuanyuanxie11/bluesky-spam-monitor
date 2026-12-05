-- Per account: the first time Bluesky's own moderation service put a rule-violation label on
-- the profile (spam, impersonation, ...). Content labels (porn, nudity) and self-labels are ignored.
select
    did,
    min(checked_at)                                              as first_label_at,
    listagg(distinct label_value, ', ') within group (order by label_value) as moderation_labels
from {{ ref('stg_bluesky__profile_labels') }}
where is_bluesky_moderation
  and not is_negated
  and label_value in (
      {%- for v in var('flag_label_values') %}'{{ v }}'{% if not loop.last %}, {% endif %}{% endfor -%}
  )
group by did
