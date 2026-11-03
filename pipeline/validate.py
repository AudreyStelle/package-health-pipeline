import json

import duckdb
from prefect import task
from prefect.cache_policies import NO_CACHE

from pipeline.config import DB_PATH, RAW_DIR, WINDOW_START
from pipeline.load import TABLES, sql
from pipeline.logs import TaskLog

# raw table -> (staging model, rows the staging model keeps; the others are dropped on purpose)
STAGING = {
    "raw_commits": ("stg_commits", "true"),
    "raw_pull_requests": ("stg_pull_requests", "true"),
    "raw_pr_reviews": ("stg_pr_reviews", "(payload->>'$.state') <> 'PENDING'"),
    "raw_releases": ("stg_releases", "not (payload->>'$.draft')::boolean"),
}

MERGE_CUTOFF_HOURS = 365 * 24  # a PR open for more than a year before it merged
COMMIT_IQR_MULTIPLIER = 3      # a week above Q3 + 3 x IQR for its repo

# repo-months verified on GitHub to have zero commits: a real gap, not data lost in the pipeline
# dask/dask: last commit before November 2026 was on 2026-09-29
KNOWN_EMPTY_MONTHS = {("dask/dask", "2026-10")}

def landed_ids():
    """Returns {(repo, endpoint): set of ids} for every record in the landed files."""
    found = {}
    for path in RAW_DIR.rglob("page_*.json"):
        page = json.loads(path.read_text())
        get_id = TABLES[page["endpoint"]][1]
        found.setdefault((page["repo"], page["endpoint"]), set()).update(str(get_id(r)) for r in page["data"])
    return found

def check_files_in_raw(con, log):
    """Every distinct (repo, id) in data/raw must be in its raw table."""
    problems = []
    for (repo, endpoint), ids in sorted(landed_ids().items()):
        table = TABLES[endpoint][0]
        in_db = {row[0] for row in sql(con, f"select id from {table} where repo = ?", [repo])}
        missing = ids - in_db
        log.info(f"Files -> raw | {repo} {endpoint}: {len(ids)} landed records, {len(missing)} missing from {table}")
        if missing:
            problems.append(f"{repo} {endpoint}: {len(missing)} landed records missing from {table}, e.g. {sorted(missing)[:5]}")
    return problems

def check_raw_vs_staging(con, log):
    """Each raw table's row count must match its staging model, after the rows staging drops on purpose."""
    problems = []
    for raw, (stg, keep) in STAGING.items():
        rows = sql(con, f"""
            select r.repo, r.raw_rows, r.kept_rows, coalesce(s.stg_rows, 0)
            from (select repo, count(*) as raw_rows, count(*) filter (where {keep}) as kept_rows
                  from {raw} group by repo) r
            left join (select repo, count(*) as stg_rows from {stg} group by repo) s using (repo)
            order by r.repo""")
        for repo, raw_rows, kept, stg_rows in rows:
            log.info(f"Raw -> staging | {repo} {raw}: {raw_rows} rows, {raw_rows - kept} dropped on purpose, "
                     f"{stg} has {stg_rows}")
            if kept != stg_rows:
                problems.append(f"{repo}: {raw} keeps {kept} rows but {stg} has {stg_rows}")
    return problems

def check_monthly_commits(con, log):
    """Every repo needs commits in every complete month of the window, except verified gaps in KNOWN_EMPTY_MONTHS."""
    months = sql(con, "select count(distinct month) from mart_repo_monthly where not is_partial_month")[0][0]
    empty = sql(con, """
        select repo, month from mart_repo_monthly
        where not is_partial_month and commits = 0
        order by repo, month""")
    log.info(f"Monthly commits: checked {months} complete months per repo, {len(empty)} repo-months with no commits")
    problems = []
    for repo, month in empty:
        if (repo, f"{month:%Y-%m}") in KNOWN_EMPTY_MONTHS:
            log.info(f"WARNING: {repo} has no commits in {month:%Y-%m} (verified genuine gap on GitHub, not a pipeline loss)")
        else:
            problems.append(f"{repo} has no commits in {month:%Y-%m}")
    return problems

def flag_merge_outliers(con, log):
    """Lists merged PRs that took longer than MERGE_CUTOFF_HOURS."""
    df = con.execute("""
        select repo, pr_number, created_at::date as created, merged_at::date as merged,
               round(hours_to_merge, 1) as hours_to_merge, round(hours_to_merge / 24, 1) as days_to_merge
        from fct_pull_requests
        where hours_to_merge > ?
        order by repo, hours_to_merge desc""", [MERGE_CUTOFF_HOURS]).df()
    total = sql(con, "select count(*) from fct_pull_requests where is_merged")[0][0]
    log.info(f"Outliers | time to merge: cutoff {MERGE_CUTOFF_HOURS} hours (365 days), "
             f"{len(df)} of {total} merged PRs flagged. Decision: keep")
    if not df.empty:
        log.info("\n" + df.to_string(index=False))
    return len(df)

def flag_commit_outliers(con, log):
    """Lists weeks whose commit count is above Q3 + COMMIT_IQR_MULTIPLIER x IQR for that repo."""
    df = con.execute(f"""
        with weeks as (
            select generate_series::date as week
            from generate_series(
                '{WINDOW_START[:10]}'::timestamp,
                (select date_trunc('week', run_time)::timestamp from int_run_time) - interval 1 week,
                interval 1 week)
        ),
        weekly as (
            select r.repo, w.week, count(c.sha) as commits
            from (select distinct repo from stg_commits) r
            cross join weeks w
            left join stg_commits c
              on c.repo = r.repo and date_trunc('week', c.committed_at)::date = w.week
            group by all
        ),
        fences as (
            select repo,
                   quantile_cont(commits, 0.75)
                     + {COMMIT_IQR_MULTIPLIER} * (quantile_cont(commits, 0.75) - quantile_cont(commits, 0.25)) as cutoff
            from weekly
            group by repo
        )
        select w.repo, w.week, w.commits, round(f.cutoff, 1) as cutoff
        from weekly w join fences f using (repo)
        where w.commits > f.cutoff
        order by w.repo, w.week""").df()
    log.info(f"Outliers | weekly commits: cutoff Q3 + {COMMIT_IQR_MULTIPLIER} x IQR per repo (complete weeks only, "
             f"empty weeks count as 0), {len(df)} weeks flagged. Decision: keep")
    if not df.empty:
        log.info("\n" + df.to_string(index=False))
    return len(df)

def describe(con, log):
    """Per repo medians and 90th percentiles of the mart durations, plus commits per week and releases per year."""
    df = con.execute("""
        select
            p.repo,
            round(quantile_cont(p.hours_to_first_review, 0.5), 1) as median_first_review_h,
            round(quantile_cont(p.hours_to_first_review, 0.9), 1) as p90_first_review_h,
            round(quantile_cont(p.hours_to_merge, 0.5), 1) as median_merge_h,
            round(quantile_cont(p.hours_to_merge, 0.9), 1) as p90_merge_h,
            round(any_value(h.commits_per_week), 1) as commits_per_week,
            round(any_value(h.releases_per_year), 1) as releases_per_year
        from fct_pull_requests p
        join mart_health_inputs h using (repo)
        group by p.repo
        order by p.repo""").df()
    log.info("Descriptive statistics (hours; medians and 90th percentiles because durations are right-skewed):\n"
             + df.to_string(index=False))
    return df.to_dict("records")

@task(name="task4_validate", cache_policy=NO_CACHE)
def validate():
    log = TaskLog("task4_validate")
    with duckdb.connect(str(DB_PATH), read_only=True) as con:
        sql(con, "set TimeZone = 'UTC'")
        problems = check_files_in_raw(con, log) + check_raw_vs_staging(con, log) + check_monthly_commits(con, log)
        if problems:
            raise ValueError("Task 4 completeness checks failed:\n" + "\n".join(problems))
        log.info("Completeness checks passed: landed files, raw tables and staging models all match")

        flag_merge_outliers(con, log)
        flag_commit_outliers(con, log)
        stats = describe(con, log)

    log.info("Task 4 finished")
    return stats