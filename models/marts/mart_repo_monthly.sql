-- One row per repo per month, January 2024 through the run month. Months with no activity show 0.
with run as (
    select run_time from {{ ref('int_run_time') }}
),

months as (
    select generate_series::date as month
    from generate_series(
        '{{ var("window_start") }}'::timestamp,
        (select date_trunc('month', run_time)::timestamp from run),
        interval 1 month
    )
),

spine as (
    select r.repo, m.month
    from (select distinct repo from {{ ref('stg_pull_requests') }}) r
    cross join months m
),

prs as (
    select * from {{ ref('fct_pull_requests') }}
),

opened as (
    select
        repo,
        date_trunc('month', created_at)::date as month,
        count(*) as prs_opened,
        median(hours_to_first_review) as median_first_review_hours,
        count(distinct author_login) filter (where not is_bot) as active_contributors
    from prs
    group by all
),

merged as (
    select
        repo,
        date_trunc('month', merged_at)::date as month,
        count(*) as prs_merged,
        median(hours_to_merge) as median_merge_hours
    from prs
    where is_merged
    group by all
),

closed_unmerged as (
    select
        repo,
        date_trunc('month', closed_at)::date as month,
        count(*) as prs_closed_unmerged
    from prs
    where is_closed_unmerged
    group by all
),

commits as (
    select
        repo,
        date_trunc('month', committed_at)::date as month,
        count(*) as commits
    from {{ ref('stg_commits') }}
    group by all
)

select
    s.repo,
    s.month,
    coalesce(o.prs_opened, 0) as prs_opened,
    coalesce(m.prs_merged, 0) as prs_merged,
    coalesce(c.prs_closed_unmerged, 0) as prs_closed_unmerged,
    coalesce(m.prs_merged, 0)
        / nullif(coalesce(m.prs_merged, 0) + coalesce(c.prs_closed_unmerged, 0), 0) as merge_ratio,
    o.median_first_review_hours,
    m.median_merge_hours,
    coalesce(cm.commits, 0) as commits,
    coalesce(o.active_contributors, 0) as active_contributors,
    s.month = (select date_trunc('month', run_time)::date from run) as is_partial_month
from spine s
left join opened o using (repo, month)
left join merged m using (repo, month)
left join closed_unmerged c using (repo, month)
left join commits cm using (repo, month)
order by s.repo, s.month
