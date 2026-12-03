# Open-Source Package Health Pipeline

**An end-to-end data pipeline that measures how healthy the development communities behind scikit-learn, dask and plotly.py are, using nearly three years of GitHub activity.**

**Tech:** Python · Prefect · DuckDB · dbt · GitHub REST and GraphQL APIs · pandas · matplotlib

![Dimension profile](plots/1_dimension_profile.png)

## Highlights

- **Built a 6-task Prefect pipeline** that extracts GitHub data, loads it into DuckDB, models and tests it with dbt, validates it in Python, scores each project and plots the results.
- **Processed 8,585 pull requests and 21,922 reviews** from January 2024 onward, with rate-limit handling, retries, resumable downloads and incremental loads.
- **Designed a composite health score** across five dimensions (responsiveness, throughput, activity, backlog and release cadence) using normalized z-scores and justified weights. Stars and forks were left out because they measure popularity, not health.
- **Cut API requests by about 96%** (307 to 11 per incremental run) and runtime from 93 s to 3 s by switching to GraphQL with concurrent fetching.
- **Scheduled the pipeline** to run automatically every month as a Prefect deployment.

## Key findings

| Rank | Package | Health score | Strongest dimension | Weakest dimension |
|---|---|---|---|---|
| 1 | dask | 0.035 | Throughput: merges PRs about 3x faster than the others | Activity: commits declining |
| 2 | plotly.py | 0.027 | Backlog: fewest stale PRs | Responsiveness: slowest reviews |
| 3 | scikit-learn | -0.062 | Responsiveness: 64% of PRs reviewed within a week | Backlog: 34% of open PRs stale |

dask and plotly.py are nearly tied, and each project is healthy in a different way. scikit-learn ranked last under both my weights and equal weights, so that result is the most solid.

*Built for DS 3022 (Data Engineering) at the University of Virginia, Fall 2026. Full project details below.*

---

## Project details

Package set B: scikit-learn/scikit-learn, dask/dask, plotly/plotly.py

This project is one Prefect flow that collects GitHub activity for three Python packages from January 1, 2024 up to the day it runs. It loads the data into DuckDB, cleans and tests it with dbt, checks it in Python, scores how healthy each project's community is, ranks them and makes plots.

The flow runs six tasks in order:

1. Extract - download data from the GitHub API and save it as JSON files
2. Load - load the JSON files into DuckDB
3. dbt - build and test the cleaned tables
4. Validate - check that nothing was lost and summarize the data
5. Score - calculate health scores and rank the repos
6. Plot - save three plots to plots/

## Files

- main.py - the Prefect flow (jtr6rd-package-health-flow) that runs all six tasks
- pipeline/config.py - settings (repos, start date, file paths)
- pipeline/logs.py - sends log messages to Prefect and to each task's log file
- pipeline/client.py - handles GitHub API requests, rate limits, errors and counting requests
- pipeline/extract.py - Task 1
- pipeline/load.py - Task 2
- pipeline/transform.py - Task 3 (runs dbt build)
- pipeline/validate.py - Task 4
- pipeline/score.py - Task 5
- pipeline/plots.py - Task 6
- models/, tests/, dbt_project.yml, profiles.yml - the dbt project
- plots/ - the saved plots

The data/, logs/, packages.duckdb, target/ and sandbox/ folders are created when the flow runs. They are in .gitignore, so they are not committed.

## Setup and how to run

```bash
python3.13 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
export GH_PAT=<your GitHub personal access token>
python main.py
```

I used Python 3.13 because the Codespace's default Python 3.14 was too new for dbt and Prefect. The venv has to be activated in every new terminal (the prompt should start with (.venv)).

The GitHub token is read from the GH_PAT environment variable. I saved it as a Codespaces secret (a read-only, fine-grained token), so it is never in any file in the repo. If GH_PAT is not set, Task 1 stops right away with an error.

Runs show up on the class Prefect server (https://sds-prefect.pods.uvarc.io) through a profile in ~/.prefect/profiles.toml, which is outside the repo.

pipeline/config.py also has optional test settings: DP2_REPOS, DP2_START and DP2_SANDBOX. I used these to test on just dask in a separate sandbox/ folder. If they are not set, the code uses the full project settings.

Each task logs to the Prefect logger and to its own file in logs/ (for example logs/task1_extract.log). dbt's own log is saved in logs/dbt/.

Pinned versions in requirements.txt: prefect 3.9.0, dbt-core 1.12.6, dbt-duckdb 1.11.1, duckdb 2.0.0, requests 2.34.2, pandas 3.1.0, matplotlib 3.11.2.

How long it takes:

- First run: about 1.5 hours and about 7,240 API requests. It needs one review request for every PR since 2024 (7,067 PRs), which is more than GitHub's 5,000 requests per hour, so the flow has to wait for the limit to reset. It was about 45 minutes of downloading plus one 35-minute wait.
- Later runs: about 2-3 minutes for the whole flow and around 300-400 API requests, because it only downloads what changed.

My first run was stopped and restarted twice, so there isn't one log line with its total. The 7,240 is the review requests plus the pages logged for each repo added together.

## Task 1: Extract

For each repo, Task 1 downloads:

- Commits since January 1, 2024 (using since=)
- Pull requests, sorted by most recently updated. It stops once a page's last PR was updated before 2024.
- Reviews - one request for every PR created since 2024, merged or not
- Releases - all of them, since there are only a few

GitHub returns 100 results per page, so the code follows the rel="next" link until there are no more pages. It logs how many records it got for each repo and endpoint.

After every request the code reads X-RateLimit-Remaining and X-RateLimit-Reset. When 50 or fewer requests are left, it sleeps until the reset time plus 5 seconds.

For errors: a 403 or 429 with Retry-After waits that many seconds and then retries. Server errors (5xx), network errors and responses that aren't valid JSON are also retried. Other errors like 404 fail right away with a clear message. Retries use Prefect with 4 tries and waits of 10, 20, 40 and 80 seconds. Every request has a 30-second timeout.

Each page is saved as its own file, like data/raw/dask__dask/commits/page_0001.json. Reviews are saved per PR, like reviews/12320/page_0001.json. Each file has repo, endpoint, url, page, fetched_at, next_url and data.

At the start of each run, Task 1 checks what's on disk:

- No data/raw/ folder: first run, so it downloads everything since 2024.
- No _LOADED file: the last run didn't finish, so it keeps the saved files, skips them and continues from the last page's next_url.
- _LOADED file exists: everything is already in DuckDB, so it deletes data/raw/ and only downloads what changed since the last run.

### Resuming after an interruption

These are from logs/task1_extract.log. I stopped my first run with Ctrl-C partway through scikit-learn's reviews:

```
2026-10-28 04:09:30,102 | INFO | No data/raw yet: first run, fetching the full window
2026-10-28 04:09:30,504 | INFO | scikit-learn/scikit-learn releases: 51 records on disk
2026-10-28 04:09:44,715 | INFO | scikit-learn/scikit-learn commits: 3336 records on disk
2026-10-28 04:11:07,537 | INFO | scikit-learn/scikit-learn pulls: 6300 records on disk
2026-10-28 04:12:37,950 | INFO | scikit-learn/scikit-learn reviews: 250/5177 PRs done
...
2026-10-28 04:21:45,775 | INFO | scikit-learn/scikit-learn reviews: 1750/5177 PRs done
   <-- stopped here (Ctrl-C)
```

When I restarted it, there was no _LOADED file, so it kept what was already downloaded. It got through the first 1,750 PRs in about 2 seconds (they took about 12 minutes to download the first time) and then started downloading again:

```
2026-10-28 04:23:33,450 | INFO | No _LOADED marker: resuming, pages already on disk will be skipped
2026-10-28 04:23:33,455 | INFO | scikit-learn/scikit-learn releases: 51 records on disk
2026-10-28 04:23:33,614 | INFO | scikit-learn/scikit-learn commits: 3336 records on disk
2026-10-28 04:23:34,490 | INFO | scikit-learn/scikit-learn pulls: 6300 records on disk
2026-10-28 04:23:35,369 | INFO | scikit-learn/scikit-learn reviews: 250/5177 PRs done
...
2026-10-28 04:23:35,608 | INFO | scikit-learn/scikit-learn reviews: 1750/5177 PRs done
2026-10-28 04:24:38,423 | INFO | scikit-learn/scikit-learn reviews: 2000/5177 PRs done   <-- new downloads start here
```

Later in that run it hit the rate limit and went to sleep. The Codespace restarted while it was sleeping, and the next run picked up the same way. scikit-learn and dask were skipped in a few seconds and plotly.py only fetched the reviews it was missing:

```
2026-10-28 04:51:23,655 | INFO | plotly/plotly.py reviews: 250/673 PRs done
2026-10-28 04:52:03,875 | WARNING | Rate limit: 50 requests left, sleeping 34.3 min until reset
   <-- stopped here
2026-10-28 18:33:47,136 | INFO | No _LOADED marker: resuming, pages already on disk will be skipped
...
2026-10-28 18:35:22,424 | INFO | Task 1 finished: 224 API requests this run
```

To protect against half-saved files, each page is first written to page_0001.json.tmp and then renamed with os.replace (see write_page in pipeline/extract.py). If it crashes while saving, only the .tmp file is left behind, never a broken .json file. If a saved page ever can't be read, read_pages deletes it so only that page gets downloaded again.

Records from the first full run:

- scikit-learn: 3,336 commits, 6,300 PRs, 5,177 PRs since 2024, 18,200 reviews, 51 releases
- dask: 1,371 commits, 1,400 PRs, 1,217 PRs since 2024, 1,985 reviews, 44 releases
- plotly.py: 2,813 commits, 800 PRs, 673 PRs since 2024, 1,586 reviews, 109 releases
- Total: 7,520 commits, 8,500 PRs, 7,067 PRs since 2024, 21,771 reviews, 204 releases

After Task 2, the row counts in DuckDB matched these totals exactly. The releases endpoint can't be filtered by date, so the 204 includes some from before 2024, and a few PRs on the last page were updated before 2024. The dbt models filter both of these to the window.

## Task 2: Load

Task 2 makes one table per endpoint: raw_commits, raw_pull_requests, raw_pr_reviews and raw_releases. Each row is one record, not one page. The columns are repo, id, updated_at, fetched_at, source_file and payload (the full JSON record).

The id is the commit sha, the PR number, or the review or release id, and each row is identified by (repo, id). Only PRs have a real updated_at, so for the others I used the closest date: the commit's committer date, the review's submitted_at and the release's published_at. If a file can't be read as JSON, the task stops with an error that names the file.

Rows are loaded with INSERT OR REPLACE on (repo, id), so a record that's already in the table gets replaced instead of added twice. Running Task 2 twice on the same files gives the same row counts, and both counts are in the log.

After all four tables load, the _load_state table saves the newest updated_at for each repo and endpoint (the "watermark"), plus the row count and time. Only after that is the _LOADED file created. That way a crash in the middle can't leave a watermark pointing past data that wasn't saved.

### Full run vs. incremental run

The full run made about 7,240 requests. The incremental run below only made 307: one page each of releases, commits and PRs per repo, plus reviews for the 297 PRs that changed. Task 1 took 93 seconds.

```
2026-11-03 22:17:05,159 | INFO | Found _LOADED: everything on disk is already in DuckDB, so starting fresh
2026-11-03 22:17:05,399 | INFO | Incremental run: using 12 watermarks from _load_state
2026-11-03 22:17:05,833 | INFO | scikit-learn/scikit-learn releases: 51 records on disk
2026-11-03 22:17:06,129 | INFO | scikit-learn/scikit-learn commits: 1 records on disk
2026-11-03 22:17:07,401 | INFO | scikit-learn/scikit-learn pulls: 100 records on disk
2026-11-03 22:17:40,728 | INFO | scikit-learn/scikit-learn reviews: 393 records on disk from 98 PRs
2026-11-03 22:17:41,129 | INFO | dask/dask releases: 44 records on disk
2026-11-03 22:17:41,364 | INFO | dask/dask commits: 1 records on disk
2026-11-03 22:17:42,527 | INFO | dask/dask pulls: 100 records on disk
2026-11-03 22:18:07,206 | INFO | dask/dask reviews: 6 records on disk from 100 PRs
2026-11-03 22:18:07,915 | INFO | plotly/plotly.py releases: 109 records on disk
2026-11-03 22:18:08,232 | INFO | plotly/plotly.py commits: 1 records on disk
2026-11-03 22:18:09,323 | INFO | plotly/plotly.py pulls: 100 records on disk
2026-11-03 22:18:38,287 | INFO | plotly/plotly.py reviews: 71 records on disk from 99 PRs
2026-11-03 22:18:38,293 | INFO | Task 1 finished: 307 API requests this run
```

The 12 watermarks are 3 repos x 4 endpoints. Releases get downloaded again every run because there's only one page of them.

In an earlier incremental run, 300 PRs came in but only 8 were new, so raw_pull_requests went from 8,500 to 8,508 rows (not 8,800). The other 292 just replaced their old rows. Commits went from 7,520 to 7,529, reviews from 21,771 to 21,787, and releases stayed at 204.

## Task 3: dbt

The dbt project has three layers:

- Staging: stg_commits, stg_pull_requests, stg_pr_reviews and stg_releases. Timestamps are cast to TIMESTAMPTZ and only the newest copy of each record is kept. Pending reviews and draft releases are removed.
- Facts: fct_pull_requests has one row per PR with merged/closed/open flags, hours to first review, merge and close, whether it's stale and whether it was approved. fct_releases has days since the previous release.
- Marts: mart_repo_monthly has one row per repo per month since January 2024 (months with no activity show 0). mart_health_inputs has one row per repo with the metrics used in Task 5.

There is also int_run_time, which uses the newest fetched_at as "now." Open PRs, stale PRs and the partial month are measured from this time instead of the clock, so rebuilding without new data gives the same results.

Bot rule: a user is a bot if their account type is Bot or their username ends in [bot]. This is applied to PR authors, reviewers and commit authors. Commits with no linked GitHub account are not counted as bots. Reviews by bots or by the PR's own author don't count as a first review or an approval. The rule is documented in schema.yml.

PR numbers like #100 exist in all three repos, so I added pr_key and commit_key, which combine the repo with the number or sha (like dask/dask#100). That gives dbt's tests one unique column to check.

days_since_previous in fct_releases is calculated before filtering to 2024, so the first release in 2024 still gets its gap to the last release of 2023.

Tests:

- Generic tests: unique and not_null on every key, relationships so every review belongs to a real PR, and accepted_values on PR state (open/closed) and review state (APPROVED, CHANGES_REQUESTED, COMMENTED, DISMISSED).
- Singular tests: no PR is closed or merged before it was created, and no review is submitted before its PR was created.

schema.yml describes every model and column, and the raw tables are declared as dbt sources. dbt build makes 9 models and runs 41 tests, and the result was PASS=50 WARN=0 ERROR=0. If anything fails, Task 3 raises an error and the flow stops. The test results print to the screen and go to logs/task3_dbt.log.

### Open PRs and medians

PRs that are still open are kept and marked as open. They are never dropped or given a fake close date. Since they don't have a merge time, the median time to merge only includes merged PRs. PRs that were never reviewed don't have a first review time either, so they're left out of that median. To make sure slow or ignored PRs still count, the score also uses pct_reviewed_within_7d, which counts never-reviewed PRs as not reviewed in time (only for PRs at least 7 days old, so brand new PRs aren't counted as failures), and pct_open_stale, which measures open PRs with no activity in 180+ days.

## Task 4: Validation

Task 4 is plain Python and doesn't run dbt. It opens packages.duckdb in read-only mode and reads the JSON files in data/raw/.

Completeness checks:

- Every record in the JSON files has to be in its raw table.
- Each raw table has to have the same number of rows as its staging model (after the pending reviews and draft releases that staging removes on purpose).
- Every repo has to have commits in every complete month.

If any check fails, the task raises an error listing every problem and the flow fails. I tested this on a sample database by deleting 2 commits on purpose. Task 4 failed with "2 landed records missing from raw_commits" and the flow ended as Failed.

dask had zero commits in October 2026. I checked GitHub and its last commit before November was on September 29, so this is a real quiet month and not lost data. I added it to KNOWN_EMPTY_MONTHS in pipeline/validate.py so it's logged as a warning instead of an error. Any other empty month still fails the task.

### Outliers

For time to merge, I flagged PRs that took more than 365 days (8,760 hours). 29 of 4,716 merged PRs (0.6%) were flagged: 24 from scikit-learn, 5 from plotly.py and none from dask. The longest was scikit-learn PR #28464 at 777.1 days (created 2024-02-19, merged 2026-04-06), and plotly.py's longest was PR #5232 at 491.5 days. I kept them because they're real PRs, usually big features that were reviewed over many months. Dropping them would make the repos look faster than they are, and capping them would make up fake merge times. The scores use medians, which barely change when 29 out of 4,716 values are large.

For weekly commits, I flagged weeks above Q3 + 3 x IQR for each repo (complete weeks only, with empty weeks counted as 0). The cutoff is separate for each repo because scikit-learn's normal week is much bigger than dask's. 6 weeks were flagged:

- dask, week of 2024-01-08: 77 commits (cutoff 42)
- dask, week of 2024-01-15: 75 commits (cutoff 42)
- dask, week of 2024-01-29: 45 commits (cutoff 42)
- dask, week of 2024-03-04: 43 commits (cutoff 42)
- plotly.py, week of 2024-10-21: 98 commits (cutoff 87)
- scikit-learn, week of 2025-10-06: 83 commits (cutoff 54)

I kept these too. They look like real bursts of work like release prep, and bots are already flagged separately. The 4 dask weeks are all early in 2024, which means dask was busier at the start and helps explain its negative commit trend in Task 5. The full lists are in logs/task4_validate.log.

### Summary statistics

I used medians and 90th percentiles instead of averages because a few very slow PRs would pull the average way up. All times are in hours.

- dask: median first review 12.3, p90 first review 211.5, median merge 12.3, p90 merge 216.8, 9.3 commits per week, 15.5 releases per year
- plotly.py: median first review 16.1, p90 first review 693.2, median merge 40.6, p90 merge 1,130.2, 19.0 commits per week, 10.2 releases per year
- scikit-learn: median first review 13.1, p90 first review 275.4, median merge 36.6, p90 merge 838.1, 22.7 commits per week, 5.3 releases per year

The 90th percentiles are 10 to 40 times bigger than the medians, so a few PRs take much longer than most. dask is the fastest. Even its slowest 10% of PRs merge in about 9 days, while plotly.py's take over 47 days. dask also has the fewest commits per week but the most releases per year, so it seems like a smaller team that releases often.

## Task 5: Health score and ranking

### Metrics

All the metrics come from mart_health_inputs, so nothing is recalculated in Python. They are all percentages, medians, rates or trends instead of raw counts. scikit-learn has about 8 times as many PRs as plotly.py, so raw counts would let it win just for being big.

Responsiveness:
- median_hours_to_first_review - median hours until the first review from someone who isn't the author or a bot (lower is better)
- pct_reviewed_within_7d - share of PRs at least 7 days old that were reviewed within 7 days (higher is better)
- pct_merged_with_approval - share of merged PRs that were approved by someone who isn't the author or a bot (higher is better)

Throughput:
- merge_rate - merged PRs / (merged + closed without merging) (higher is better)
- median_hours_to_merge - median hours from opening a PR to merging it (lower is better)

Activity:
- commit_trend - slope of monthly commits over complete months (regr_slope), divided by the repo's average monthly commits (higher is better)

Backlog:
- pct_open_stale - share of open PRs with no activity in 180+ days (lower is better)

Release cadence:
- releases_per_year - releases per year (higher is better)
- release_gap_cv - standard deviation / mean of the days between releases, so lower means more regular (lower is better)

commit_trend is my trend metric because it shows whether activity is going up or down, not just how much there is. The current month isn't finished, so it's left out. I divided the slope by the repo's average month because +5 commits per month means a lot for a small project and not much for a big one. dask's value of -0.075 means its commits drop by about 7.5% of a normal month every month.

I left out commits_per_week and avg_monthly_contributors on purpose. They're in the mart and used in Tasks 4 and 6, but they mostly measure how big a project is, not how healthy it is. I didn't use stars or forks because they measure popularity.

### Scoring

First, each metric is turned into a z-score: (repo's value - average of the 3 repos) / standard deviation. This puts everything on the same scale, so something like median_hours_to_merge (around 12 to 40) doesn't drown out merge_rate (around 0.7 to 0.9). For metrics where lower is better, I multiply the z-score by -1 so that higher always means healthier. If a metric is missing for a repo, it gets logged as a warning and scored as 0 (average) instead of crashing.

Next, each dimension's subscore is the average of its metrics' z-scores. Averaging means responsiveness (3 metrics) doesn't count 3 times as much as activity (1 metric).

Last, the final score is a weighted sum of the five subscores. The weights are in WEIGHTS in pipeline/score.py and add up to 1:

- Responsiveness: 0.30. Quick reviews are the clearest sign that maintainers are paying attention, and contributors who wait weeks for a review often give up. It also has 3 metrics, so it's the best measured.
- Throughput: 0.25. Shows whether contributions actually get merged and how fast.
- Activity: 0.15. Shows if development is growing or slowing. It's lower because it's only one metric, and a burst of work early in the window (like dask's early 2024 weeks) can make the trend look worse than it really is.
- Backlog: 0.15. A pile of abandoned PRs means the team can't keep up. It's lower because some projects leave PRs open on purpose for long-term ideas.
- Release cadence: 0.15. Regular releases get work to users. It's lower because some big projects release less often on purpose to stay stable.

Responsiveness and throughput get 55% together because they're what contributors actually experience. The other three depend more on project size and the project's own choices.

### Ranking

From the latest run (printed, saved in logs/task5_score.log and written to the health_scores table):

1. dask/dask - score 0.035 (responsiveness -0.349, throughput 1.300, activity -1.413, backlog 0.260, release cadence -0.085)
2. plotly/plotly.py - score 0.027 (responsiveness -0.623, throughput -0.406, activity 0.748, backlog 1.074, release cadence 0.283)
3. scikit-learn/scikit-learn - score -0.062 (responsiveness 0.972, throughput -0.894, activity 0.666, backlog -1.334, release cadence -0.198)

The top two are almost tied, and each repo is healthy in a different way. dask is best at throughput. It merges PRs the fastest (median 12.3 hours, about 3 times faster than the others), merges the highest share of them (87%) and releases the most. But its activity is the weakest since its commits are going down and it had no commits in October 2026. It also has the lowest share of approved merges (76%) and the least regular releases. plotly.py has the best backlog, release cadence and commit trend, but it's the slowest to review and merge (16.1 and 40.6 hours). scikit-learn is the most responsive, with 64% of PRs reviewed within a week and almost 99% of merges approved, but it has the most stale PRs (34%), the lowest merge rate (69%) and the fewest releases (5.3 per year). That makes sense for a big, careful project.

I also tried equal weights (0.20 each) to see how much the weights matter. With equal weights, plotly.py comes first (0.215), dask second (-0.057) and scikit-learn third (-0.158). scikit-learn is last either way, so that result is solid, but dask and plotly.py switch places depending on how much responsiveness and throughput count. My weights reward dask's fast merging, while equal weights give more credit to plotly.py's small backlog and steady releases.

The scores are all close to 0 because z-scores across 3 repos always average to 0. A score just means healthier or less healthy than the average of these 3 repos, not an absolute grade.

## Task 6: Plots

Each repo has the same color in every plot (scikit-learn blue, dask orange, plotly.py green). Hours are on a log scale because a few very slow months would squash everything else. The plots read from the dbt marts and the health_scores table.

### 1. Dimension profile

![Dimension profile](plots/1_dimension_profile.png)

This plot has one panel per repo, in order from healthiest to least healthy, with the rank and score in each title. Each bar is one dimension's subscore, and the line at 0 is the average of the three repos, so bars to the right mean healthier than average. dask's biggest strength is throughput (+1.30) and its biggest weakness is activity (-1.41). scikit-learn is almost the opposite: it's the only repo above average on responsiveness (+0.97) but the worst on backlog (-1.33) and throughput (-0.89). plotly.py is above average on activity, backlog and release cadence and below average on responsiveness and throughput. Because each repo is strong in different places, the strengths and weaknesses mostly cancel out, which is why all three final scores are within 0.1 of each other.

### 2. Monthly trends

![Monthly trends](plots/2_monthly_trends.png)

This plot has eight panels from mart_repo_monthly (PRs opened, PRs merged, PRs closed without merging, merge ratio, median time to first review, median time to merge, commits and active PR authors) with one line per repo from January 2024 to now. The last month is shaded gray because it isn't over yet. scikit-learn is much bigger than the other two, with about 100-270 PRs opened and 40-90 active authors a month, which is why I used percentages and medians instead of counts in the score. The most interesting trend is that scikit-learn's PRs closed without merging went up from about 20 a month in 2024 to 60-90 in 2026, so its merge ratio dropped from about 0.85 to about 0.5, which is the main reason its throughput score is low. dask's commits fell from about 240 in January 2024 to almost none by late 2026 and its merges dropped off at the end, which matches its low activity score and the empty October. plotly.py had a jump to about 250 commits a month in early 2025 but was steady otherwise. Review and merge times jump around a lot for the two smaller repos, while scikit-learn's stay steadier at around 10-40 hours to first review.

### 3. Review speed vs. merge ratio by month

![Review vs merge](plots/3_review_vs_merge.png)

Each bubble in this plot is one repo in one complete month. The x-axis is the median hours to first review that month (log scale), the y-axis is the merge ratio, the bubble size is the number of active PR authors and the color is the repo. I used one bubble per month instead of one per repo because only 3 bubbles wouldn't show much. scikit-learn's bubbles are big and grouped together, with reviews taking 5-30 hours almost every month, but its merge ratio goes from about 0.9 all the way down to about 0.43, so it reviews quickly but turns down more PRs over time. dask and plotly.py have small bubbles spread all over the chart, from under an hour to several hundred hours, because with only a few authors one slow month changes their numbers a lot. Most of their months are near the top (0.8-1.0), which is why both beat scikit-learn on merge rate. The few bubbles in the bottom right (merge ratio under 0.2 with reviews taking days) are dask's and plotly.py's worst months and line up with dask's slowdown in late 2026. Overall, this shows that fast reviews don't guarantee a high merge ratio.

## Problems I ran into

- Python 3.14 was too new for dbt and Prefect, so I made a .venv with Python 3.13.
- When the venv wasn't activated, Task 3 couldn't find dbt and the flow failed (no data was lost). I changed transform.py to look for dbt next to the Python that's running first, and the error message now says how to fix it.
- DuckDB 2.0 gave an "unfinished result" error because it blocks a connection until a query's result is fully read. I added a small sql() helper that always reads the full result, and every query uses it.
- In DuckDB, payload->'user'->>'type' = 'Bot' was read the wrong way and caused an error. I wrapped the JSON lookups in parentheses and used the path style (payload->>'$.user.type') = 'Bot'.
- dask's empty October made Task 4 fail. I checked GitHub, confirmed it was a real quiet month and added it to KNOWN_EMPTY_MONTHS.
- The "nanobind leaked" messages when Python exits are a known DuckDB 2.0 warning and don't affect the data.

## Extended items

All four extended items are done.

New files: pipeline/limiter.py, pipeline/graphql.py, deploy.py and DEPLOYMENTS.md.

### API Odometer

The shared limiters in pipeline/limiter.py count every GitHub request. Only Task 1 calls GitHub, so the Task 1 total is the total for the whole flow run. Task 1 logs it at the end, for example: Task 1 finished: 11 API requests this run (7 REST, 4 GraphQL).

### Concurrent fetching

fetch_repo is mapped over the 3 repos with Prefect's .map, so all 3 download at the same time. They share one limiter for each API. The limiter uses a lock, so the total stays under the hourly limit and every request is counted once. Set DP2_CONCURRENT=0 to fetch one repo at a time.

Test with all 3 repos, a window starting 2026-10-01 and REST:

| | One at a time | Concurrent |
|---|---|---|
| Task 1 runtime | 103.5 s | 65.7 s |
| API requests | 358 | 358 |

On a real incremental run, Task 1 went from 93 s to 33.5 s with the same 307 requests.

### GraphQL ingestion

pipeline/graphql.py gets PRs and their reviews from the GitHub GraphQL API. Each query returns 100 PRs with their reviews and uses cursor pagination (endCursor). It tracks the 5,000 point hourly budget from the rateLimit field of every response.

The results are changed into the same fields the REST API returns and saved in the same landing files, so Task 2 and the dbt models did not change. A review's databaseId is the same as its REST id, so GraphQL rows replace REST rows instead of adding copies. On the first GraphQL run on the real data, the row counts stayed the same (8,585 PRs and 21,922 reviews). Set DP2_PR_SOURCE=rest to use REST instead.

Test with all 3 repos, one at a time, and a window starting 2026-10-01. Both landed the same 700 PRs and 371 reviews:

| | REST | GraphQL |
|---|---|---|
| PR and review requests | 350 | 7 |
| Task 1 requests | 358 | 15 |
| Task 1 runtime | 131.0 s | 18.6 s |

On a real incremental run with GraphQL and concurrent fetching, Task 1 used 11 requests in 3.2 s. Before, it used 307 requests in 93 s.

### Scheduled deployment

deploy.py serves the flow as the deployment monthly-incremental on the class Prefect server. It runs at 06:00 UTC on the 28th of every month (cron 0 6 28 * *). Each scheduled run is incremental. DEPLOYMENTS.md has the deployment command and the log of a manual run (spectacular-rat), where all 6 tasks completed. I started that run with prefect deployment run because I could not log in to the Prefect UI at the time.
