-- One row per status check. "deleted" = the server no longer has the repo (RepoNotFound).
with source as (
    select * from {{ source('bluesky_raw', 'account_status') }}
)

select
    did,
    checked_at,
    lower(status)                                       as account_state,
    lower(status) in ('takendown', 'suspended')         as is_moderated,
    http_status,
    error                                               as error_message,
    run_id
from source
where status is not null
qualify row_number() over (partition by did, checked_at order by run_id) = 1
