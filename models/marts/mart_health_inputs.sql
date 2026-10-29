-- One row per repo. Every column is a rate, share, median, or slope, never a raw count,
-- so big projects don't win by size alone.
with run as (
    select
        run_time,
        date_diff('day', '{{ var("window_start") }}'::timestamptz, run_time) as window_days
    from {{ ref('int_run_time') }}
),

prs as (
    select
        repo,
        median(hours_to_first_review) as median_hours_to_first_review,
        avg(reviewed_within_7d::int) filter (
            where created_at <= (select run_time from run) - interval 7 days
        ) as pct_reviewed_within_7d,
        avg(has_approving_review::int) filter (where is_merged) as pct_merged_with_approval,
        median(hours_to_merge) as median_hours_to_merge,
        sum(is_merged::int) / nullif(sum(is_merged::int) + sum(is_closed_unmerged::int), 0) as merge_rate,
        avg(is_stale::int) filter (where is_open) as pct_open_stale
    from {{ ref('fct_pull_requests') }}
    group by repo
),

commits as (
    select
        repo,
        count(*) / ((select window_days from run) / 7.0) as commits_per_week
    from {{ ref('stg_commits') }}
    where committed_at >= '{{ var("window_start") }}'::timestamptz
    group by repo
),

-- slope of monthly commits over complete months, divided by the average month,
-- so it reads as "share of a typical month gained or lost per month"
trend as (
    select
        repo,
        regr_slope(commits, date_diff('month', '{{ var("window_start") }}'::date, month))
            / nullif(avg(commits), 0) as commit_trend,
        avg(active_contributors) as avg_monthly_contributors
    from {{ ref('mart_repo_monthly') }}
    where not is_partial_month
    group by repo
),

releases as (
    select
        repo,
        count(*) / ((select window_days from run) / 365.25) as releases_per_year,
        stddev_samp(days_since_previous) / nullif(avg(days_since_previous), 0) as release_gap_cv
    from {{ ref('fct_releases') }}
    group by repo
)

select
    p.repo,
    c.commits_per_week,
    t.commit_trend,
    p.median_hours_to_first_review,
    p.pct_reviewed_within_7d,
    p.pct_merged_with_approval,
    p.median_hours_to_merge,
    p.merge_rate,
    p.pct_open_stale,
    r.releases_per_year,
    r.release_gap_cv,
    t.avg_monthly_contributors
from prs p
left join commits c using (repo)
left join trend t using (repo)
left join releases r using (repo)
order by p.repo
