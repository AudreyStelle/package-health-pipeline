-- Run time = the newest fetched_at in the raw tables, so a rebuild without new data gives the same results.
select max(fetched_at)::timestamptz as run_time
from (
    select fetched_at from {{ source('raw', 'raw_commits') }}
    union all
    select fetched_at from {{ source('raw', 'raw_pull_requests') }}
    union all
    select fetched_at from {{ source('raw', 'raw_pr_reviews') }}
    union all
    select fetched_at from {{ source('raw', 'raw_releases') }}
)
