-- One row per submitted review. PENDING reviews are dropped because they have no submitted_at.
with latest as (
    select *
    from {{ source('raw', 'raw_pr_reviews') }}
    qualify row_number() over (partition by repo, id order by fetched_at desc) = 1
),

parsed as (
    select
        id as review_id,
        repo,
        regexp_extract((payload->>'$.pull_request_url'), '(\d+)$', 1)::integer as pr_number,
        (payload->>'$.user.login') as reviewer_login,
        coalesce(
            (payload->>'$.user.type') = 'Bot' or (payload->>'$.user.login') like '%[bot]',
            false
        ) as is_bot,
        (payload->>'$.state') as state,
        (payload->>'$.submitted_at')::timestamptz as submitted_at,
        fetched_at::timestamptz as fetched_at
    from latest
    where (payload->>'$.state') <> 'PENDING'
)

select
    review_id,
    repo,
    pr_number,
    repo || '#' || pr_number as pr_key,
    reviewer_login,
    is_bot,
    state,
    submitted_at,
    fetched_at
from parsed
