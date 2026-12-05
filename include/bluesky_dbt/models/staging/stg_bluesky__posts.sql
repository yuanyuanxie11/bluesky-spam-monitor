-- One row per post, with simple content features used to compare accounts.
with source as (
    select uri, did, fetched_at, try_parse_json(raw_json) as j
    from {{ source('bluesky_raw', 'posts') }}
),

parsed as (
    select
        uri,
        did,
        fetched_at,
        convert_timezone('UTC', j:record:createdAt::timestamp_tz)::timestamp_ntz  as created_at,
        j:record:text::string                                  as post_text,
        j:record:langs[0]::string                              as lang,
        j:record:reply is not null                             as is_reply,
        to_varchar(j:record:facets)                            as facets_json,
        coalesce(j:record:embed:external:uri::string,
                 regexp_substr(to_varchar(j:record:facets), 'https?://[^"]+'))  as first_link_url,
        j:record:embed:"$type"::string                         as embed_type,
        coalesce(array_size(j:labels), 0)                      as n_post_labels
    from source
    where j is not null
)

select
    uri,
    did,
    created_at,
    fetched_at,
    post_text,
    lang,
    is_reply,
    regexp_count(coalesce(facets_json, ''), 'facet#link') > 0
        or coalesce(embed_type, '') ilike '%external%'         as has_link,
    regexp_count(coalesce(facets_json, ''), 'facet#mention')    as n_mentions,
    regexp_count(coalesce(facets_json, ''), 'facet#tag')        as n_hashtags,
    coalesce(embed_type, '') ilike '%images%'                   as has_image,
    n_post_labels,
    -- host of the first link (www. removed), and its registered domain (last two labels), so
    -- different subdomains of one site (a.example.me, b.example.me) group together
    lower(regexp_replace(regexp_substr(first_link_url, 'https?://([^/?#"]+)', 1, 1, 'e', 1), '^www\\.', '')) as link_host,
    regexp_substr(lower(regexp_substr(first_link_url, 'https?://([^/?#":]+)', 1, 1, 'e', 1)), '[^.]+\\.[^.]+$') as link_domain,
    -- fingerprint of the text without links, @mentions, #tags, digits and punctuation,
    -- so copies of the same message match; very short texts ("gm") are left out
    case
        when length(regexp_replace(lower(post_text), '(https?://\\S+|@\\S+|#\\S+|[^a-z ])', '')) >= 20
        then md5(trim(regexp_replace(regexp_replace(lower(post_text), '(https?://\\S+|@\\S+|#\\S+|[^a-z ])', ''), ' +', ' ')))
    end                                                         as text_fingerprint
from parsed
qualify row_number() over (partition by uri order by fetched_at desc) = 1
