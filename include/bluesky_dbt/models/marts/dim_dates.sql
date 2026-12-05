-- One row per calendar day from the first sampled sign-up to today.
with bounds as (
    select min(created_at)::date as first_day from {{ ref('stg_bluesky__accounts') }}
),
spine as (
    select dateadd('day', seq4(), b.first_day) as date_day
    from bounds b, table(generator(rowcount => 400))
)

select
    date_day,
    dayname(date_day)                    as day_of_week,
    dayofweekiso(date_day) in (6, 7)     as is_weekend,
    weekofyear(date_day)                 as week_of_year
from spine
where date_day <= current_date()
