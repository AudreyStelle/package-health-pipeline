-- One row per PR created in the window. Open PRs are kept with null closed_at and merged_at.
with run as (
    select run_time from {{ ref('int_run_time') }}
),

prs as (
    select *
    from {{ ref('stg_pull_requests') }}
    where created_at >= '{{ var("window_start") }}'::timestamptz
),

-- only reviews by someone other than the PR author, and not by a bot
reviews as (
    select
        r.pr_key,
        min(r.submitted_at) as first_review_at,
        bool_or(r.state = 'APPROVED') as has_approving_review
    from {{ ref('stg_pr_reviews') }} r
    join prs p on r.pr_key = p.pr_key
    where not r.is_bot
      and r.reviewer_login is distinct from p.author_login
    group by r.pr_key
),

measured as (
    select
        p.pr_key,
        p.repo,
        p.pr_number,
        p.author_login,
        p.is_bot,
        p.state,
        p.created_at,
        p.updated_at,
        p.closed_at,
        p.merged_at,
        p.merged_at is not null as is_merged,
        p.state = 'closed' and p.merged_at is null as is_closed_unmerged,
        p.state = 'open' as is_open,
        r.first_review_at,
        date_diff('second', p.created_at, r.first_review_at) / 3600.0 as hours_to_first_review,
        date_diff('second', p.created_at, p.merged_at) / 3600.0 as hours_to_merge,
        date_diff('second', p.created_at, p.closed_at) / 3600.0 as hours_to_close,
        coalesce(r.has_approving_review, false) as has_approving_review,
        run.run_time
    from prs p
    left join reviews r on p.pr_key = r.pr_key
    cross join run
)

select
    * exclude (run_time),
    coalesce(hours_to_first_review <= 168, false) as reviewed_within_7d,
    is_open and updated_at < run_time - interval 180 days as is_stale
from measured
