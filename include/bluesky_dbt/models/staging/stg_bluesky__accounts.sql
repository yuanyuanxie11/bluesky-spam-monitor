-- One row per account: who signed up, when, and on which Bluesky server.
with source as (
    select * from {{ source('bluesky_raw', 'plc_accounts') }}
)

select
    did,
    lower(handle)                                                        as handle,
    split_part(lower(handle), '.', 1)                                    as handle_name,
    replace(replace(pds_endpoint, 'https://', ''), '.host.bsky.network', '') as pds_host,
    created_at,                                                          -- UTC, from the PLC genesis operation
    loaded_at
from source
qualify row_number() over (partition by did order by loaded_at) = 1     -- a backfill can load a DID twice
