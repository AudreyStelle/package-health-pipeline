# Open Source Package Health: GitHub Data Pipeline

**DS 3022 · Data Project 2** · Package set **B**: `scikit-learn/scikit-learn`, `dask/dask`, `plotly/plotly.py`

This project uses one Prefect flow to collect GitHub activity for three Python packages from January 1, 2024 up to the day it runs. It then scores how healthy each project's community is and ranks them.

The flow has six steps:

```
GitHub API ──1 Extract──▶ data/raw/*.json ──2 Load──▶ packages.duckdb ──3 dbt──▶ cleaned tables
          ──4 Validate──▶ 5 Score and rank ──6 Plot──▶ plots/*.png
```

## What's in this repo

| Path | What it does |
| --- | --- |
| `main.py` | The Prefect flow (`jtr6rd-package-health-flow`). It runs the six tasks in order. |
| `pipeline/config.py` | Settings: the repos, the start date and the file paths |
| `pipeline/logs.py` | Sends every log message to Prefect and to the task's own log file |
| `pipeline/client.py` | Talks to the GitHub API: adds the token, counts requests and handles rate limits and errors |
| `pipeline/extract.py` | Task 1: downloads data from GitHub and saves it as JSON files |
| `pipeline/load.py` | Task 2: loads the JSON files into DuckDB |
| `pipeline/transform.py` | Task 3: runs `dbt build` |
| `pipeline/validate.py` | Task 4: checks that no data was lost, finds outliers and prints summary statistics |
| `pipeline/score.py` | Task 5: calculates the health scores and ranks the repos |
| `pipeline/plots.py` | Task 6: makes the three plots |
| `models/`, `tests/`, `dbt_project.yml`, `profiles.yml` | The dbt project (models and tests) |
| `plots/` | The saved plots |
| `data/`, `logs/`, `packages.duckdb`, `target/`, `sandbox/` | Created when the flow runs. These are in `.gitignore`, so they are not committed. |

## How to set up and run

```bash
python3.13 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
export GH_PAT=<your GitHub personal access token>
python main.py
```

- **Python version:** use Python 3.13. The Codespace's default Python 3.14 is too new for dbt and Prefect. Run `source .venv/bin/activate` in every new terminal; the prompt should start with `(.venv)`.
- **Your GitHub token:** the code reads it from the `GH_PAT` environment variable. I stored it as a Codespaces secret (a read-only, fine-grained token), so it never appears in any file. If `GH_PAT` isn't set, Task 1 stops right away with an error message.
- **Prefect server:** runs show up on the class server (https://sds-prefect.pods.uvarc.io) through a Prefect profile in `~/.prefect/profiles.toml`, which is outside the repo.
- **Optional test settings:** `pipeline/config.py` reads `DP2_REPOS` (which repos to use), `DP2_START` (the start date) and `DP2_SANDBOX` (puts data, the database and logs in a separate `sandbox/` folder). Without them, the code uses the full project settings, so `python main.py` from a clean clone runs the full pipeline.
- **Logs:** each task writes to the Prefect logger and to its own log file in `logs/` (for example, `logs/task1_extract.log`). dbt's own log is saved in `logs/dbt/`.

**Pinned versions** (in `requirements.txt`): prefect 3.9.0, dbt-core 1.12.6, dbt-duckdb 1.11.1, duckdb 2.0.0, requests 2.34.2, pandas 3.1.0, matplotlib 3.11.2.

**How long it takes**

| Run | What happens | Time | API requests |
| --- | --- | --- | --- |
| First run | Downloads everything since 2024, including one review request for every PR (7,067 PRs). That's more than GitHub's limit of 5,000 requests per hour, so the flow has to wait for the limit to reset. | About **1.5 hours** (about 45 minutes of downloading plus one 35-minute wait) | About **7,240** |
| Later runs | Only downloads what changed since the last run | About **2–3 minutes** for the whole flow | About **300–400** |

My first run was stopped and restarted twice (see below), so no single log line shows its total request count. The 7,240 is the sum of the review requests and pages logged for each repo.

## Task 1: Extract

**What gets downloaded for each repo:**
- **Commits** since January 1, 2024
- **Pull requests**, newest updates first. The code stops once a page's last PR was updated before 2024.
- **Reviews**, one request for every PR created since 2024, merged or not
- **Releases**, all of them, since there are only a few

**How it works:**
- **Pages:** GitHub returns 100 results at a time. The code follows the `rel="next"` link until there are no pages left, and logs how many records it got for each repo.
- **Rate limit:** after every request, the code reads `X-RateLimit-Remaining` and `X-RateLimit-Reset`. When 50 or fewer requests are left, it sleeps until the reset time plus 5 seconds.
- **Errors:**
  - 403 or 429 with `Retry-After` (secondary rate limit): waits that many seconds, then retries.
  - 5xx server errors, network errors and responses that aren't valid JSON: retried.
  - Other errors, like 404: fail right away with a clear message.
  - Retries use Prefect: 4 tries with growing waits of 10, 20, 40 and 80 seconds. Every request has a 30-second timeout.
- **Saving:** each page is saved as its own file, like `data/raw/dask__dask/commits/page_0001.json`. Reviews are saved per PR, like `reviews/12320/page_0001.json`. Each file holds `repo`, `endpoint`, `url`, `page`, `fetched_at`, `next_url` and `data`.

**Starting over vs. picking up where it left off:**
- **No `data/raw/` yet:** first run, so it downloads everything since 2024.
- **`data/raw/_LOADED` is missing:** the last run didn't finish. The code keeps the files already downloaded, skips them and continues from the last saved page's `next_url`.
- **`_LOADED` is there:** everything is already in the database. The code deletes `data/raw/` and downloads only what changed since the last run.

### Proof that resuming works

These lines are from `logs/task1_extract.log`. I stopped my first run with Ctrl-C partway through scikit-learn's reviews:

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

When I restarted it, the code saw there was no `_LOADED` file, so it kept what was already downloaded. It skipped the first 1,750 PRs in about 2 seconds (downloading them the first time took about 12 minutes), then kept going from there:

```
2026-10-28 04:23:33,450 | INFO | No _LOADED marker: resuming, pages already on disk will be skipped
2026-10-28 04:23:33,455 | INFO | scikit-learn/scikit-learn releases: 51 records on disk
2026-10-28 04:23:33,614 | INFO | scikit-learn/scikit-learn commits: 3336 records on disk
2026-10-28 04:23:34,490 | INFO | scikit-learn/scikit-learn pulls: 6300 records on disk
2026-10-28 04:23:35,369 | INFO | scikit-learn/scikit-learn reviews: 250/5177 PRs done
...
2026-10-28 04:23:35,608 | INFO | scikit-learn/scikit-learn reviews: 1750/5177 PRs done
2026-10-28 04:24:38,423 | INFO | scikit-learn/scikit-learn reviews: 2000/5177 PRs done   <-- new downloads start again here
```

Later in that run, the code hit the rate limit and went to sleep. It was stopped again while sleeping (the Codespace restarted), and the next run picked up the same way. scikit-learn and dask were skipped in a few seconds, and plotly.py only fetched the reviews it was missing:

```
2026-10-28 04:51:23,655 | INFO | plotly/plotly.py reviews: 250/673 PRs done
2026-10-28 04:52:03,875 | WARNING | Rate limit: 50 requests left, sleeping 34.3 min until reset
   <-- stopped here
2026-10-28 18:33:47,136 | INFO | No _LOADED marker: resuming, pages already on disk will be skipped
...
2026-10-28 18:35:22,424 | INFO | Task 1 finished: 224 API requests this run
```

**Protecting against half-saved files:** each page is first saved as `page_0001.json.tmp`, then renamed to `page_0001.json` with `os.replace` (see `write_page` in `pipeline/extract.py`). If the program crashes while saving, only the `.tmp` file is left, never a broken `.json` file. And if a saved page ever can't be read, `read_pages` deletes it so just that page gets downloaded again.

**How many records the first run got:**

| Repo | Commits | PRs downloaded | PRs since 2024 (review requests) | Reviews | Releases |
| --- | --- | --- | --- | --- | --- |
| scikit-learn/scikit-learn | 3,336 | 6,300 | 5,177 | 18,200 | 51 |
| dask/dask | 1,371 | 1,400 | 1,217 | 1,985 | 44 |
| plotly/plotly.py | 2,813 | 800 | 673 | 1,586 | 109 |
| **Total** | **7,520** | **8,500** | **7,067** | **21,771** | **204** |

After Task 2, every table's row count in DuckDB matched these totals exactly, so nothing was lost or doubled. Releases aren't filtered by date in the API, so the 204 includes releases from before 2024. A few PRs on the last page were also updated before 2024. The dbt models filter both to the window.

## Task 2: Load

- **Tables:** there is one table per type of data: `raw_commits`, `raw_pull_requests`, `raw_pr_reviews` and `raw_releases`. Each row is one record (one commit, one PR, and so on).
- **Columns:** each table has `repo`, `id`, `updated_at`, `fetched_at`, `source_file` and `payload` (the full record from GitHub).
- **IDs:** a commit's ID is its `sha`, a PR's is its `number`, and reviews and releases use their `id`. Each row is identified by `(repo, id)`.
- **`updated_at`:** PRs have a real `updated_at`. Commits, reviews and releases don't, so I used the closest date each one has: the commit's committer date, the review's `submitted_at` and the release's `published_at`.
- **Bad files:** if a file can't be read as JSON, the task stops with an error that names the file instead of skipping it silently.
- **No duplicates:** rows are inserted with `INSERT OR REPLACE` on `(repo, id)`. If a record is already in the table, it gets replaced instead of added again. Running Task 2 twice on the same files gives the same row counts, and both counts are logged.
- **Remembering where it left off:** after all four tables load, the `_load_state` table saves the newest `updated_at` for each repo and data type, plus the row count and load time. Only then is the `_LOADED` file created. So a crash in the middle never leaves the watermarks pointing past data that wasn't saved.

### First run vs. later runs

The first run made about **7,240** requests. The later run below made only **307**: one page each of releases, commits and PRs for each repo, plus review requests for just the 297 PRs that changed. Task 1 took 93 seconds.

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

The 12 "watermarks" are the saved starting points: 3 repos × 4 types of data. Releases get downloaded again every time because there's only one page of them.

**Upserts on the real data:** in an earlier incremental run, 300 PRs came in but only 8 were new. The other 292 replaced their existing rows, so the table went from 8,500 to 8,508 rows instead of 8,800:

| Table | Records in files | Rows before | Rows after | New rows |
| --- | --- | --- | --- | --- |
| raw_commits | 12 | 7,520 | 7,529 | 9 |
| raw_pull_requests | 300 | 8,500 | 8,508 | 8 |
| raw_pr_reviews | 596 | 21,771 | 21,787 | 16 |
| raw_releases | 204 | 204 | 204 | 0 |

## Task 3: dbt models and tests

| Layer | Models |
| --- | --- |
| Staging (cleaned copies of the raw tables) | `stg_commits`, `stg_pull_requests`, `stg_pr_reviews`, `stg_releases`. Dates are converted to `TIMESTAMPTZ` and only the newest copy of each record is kept. Pending reviews and draft releases are removed. |
| Run time | `int_run_time`: the newest `fetched_at` in the raw tables |
| Facts (one row per PR or release) | `fct_pull_requests`: whether each PR was merged, closed or is still open; hours to first review, to merge and to close; whether it's stale; and whether it was approved. `fct_releases`: days since the previous release. |
| Marts (summaries) | `mart_repo_monthly`: one row per repo per month since January 2024, with 0 for months with no activity. `mart_health_inputs`: one row per repo with each metric used in the score. |

- **Bots:** a user counts as a bot if their account type is `Bot` or their username ends in `[bot]`. This is checked for PR authors, reviewers and commit authors. Commits with no linked GitHub account are not counted as bots. Reviews by bots, or by the PR's own author, don't count as a "first review" or an "approval." The rule is documented in `schema.yml`.
- **Unique keys:** a PR number like #100 exists in all three repos, so the number alone isn't unique. I added `pr_key` and `commit_key`, which combine the repo with the number or sha (for example `dask/dask#100`), so dbt's tests can check one column.
- **Run time:** "now" means the newest `fetched_at`, not the clock. Open PRs, stale PRs and the partial month are all measured against it, so rebuilding without new data gives exactly the same results.
- **Release gaps:** `days_since_previous` is calculated *before* filtering to 2024, so the first release in 2024 still measures its gap to the last release from 2023.
- **Built-in tests:** `unique` and `not_null` on every key, `relationships` so every review belongs to a real PR, and `accepted_values` so PR states are only open/closed and review states are only APPROVED, CHANGES_REQUESTED, COMMENTED or DISMISSED.
- **Custom tests:** no PR can be closed or merged before it was created, and no review can come before its PR was created.
- **Documentation:** `schema.yml` describes every model and column. The raw tables are listed as dbt sources.
- **Result:** `dbt build` makes 9 models and runs 41 tests (39 built-in and 2 custom): `PASS=50 WARN=0 ERROR=0`. If any model or test fails, Task 3 raises an error and the flow stops. Test results print to the screen and go to `logs/task3_dbt.log`.

### How open PRs are handled

PRs that are still open are **kept** and marked as open. They are never removed or given a fake close date.
- **Time to merge:** open PRs don't have a merge time, so the median time to merge only includes merged PRs.
- **Time to first review:** PRs that were never reviewed don't have a review time either, so they're left out of that median.
- **Why that's okay:** so slow or ignored PRs still count against a repo, the score also uses `pct_reviewed_within_7d`. This counts never-reviewed PRs as *not* reviewed in time. It only looks at PRs at least 7 days old, so brand-new PRs aren't counted as failures. `pct_open_stale` measures open PRs with no activity in 180+ days.

## Task 4: Validation

Task 4 is plain Python and doesn't run dbt. It connects to `packages.duckdb` in read-only mode and reads the JSON files in `data/raw/`.

**Checking nothing was lost:**
- Every record in the JSON files must be in its raw table.
- Each raw table must have the same number of rows as its staging model, after the rows staging removes on purpose (pending reviews and draft releases).
- Every repo must have commits in every complete month.
- If any check fails, the flow stops with an error that lists every problem.
- **I tested that it really fails:** on a sample database, I deleted 2 commits on purpose. Task 4 failed with "2 landed records missing from raw_commits," named the missing commits, and the flow ended as Failed.

**One exception: dask in October 2026.** dask had **zero commits in October 2026**. Its last commit before November was on September 29, which I confirmed on GitHub. This is a real quiet month, not lost data, so it's listed in `KNOWN_EMPTY_MONTHS` in `pipeline/validate.py` and logged as a warning instead of an error. Any other empty month still stops the flow.

### Outliers

**Slow merges:** I flagged PRs that took more than **365 days** (8,760 hours) to merge. 29 of 4,716 merged PRs (0.6%) were flagged:

| Repo | Flagged | Longest |
| --- | --- | --- |
| scikit-learn | 24 | PR #28464: 777.1 days (created 2024-02-19, merged 2026-04-06) |
| plotly.py | 5 | PR #5232: 491.5 days (created 2025-06-17, merged 2026-10-22) |
| dask | 0 | none |

**I kept them.** These are real PRs, usually big features reviewed over many months. Dropping them would make scikit-learn and plotly.py look faster than they really are, and capping them would invent fake merge times. The scores use medians, which barely move when 29 of 4,716 values are very large.

**Busy commit weeks:** I flagged weeks with more commits than **Q3 + 3 × IQR** for that repo (complete weeks only; weeks with no commits count as 0). The cutoff is set separately for each repo because scikit-learn's normal week is much bigger than dask's. 6 weeks were flagged:

| Repo | Week | Commits | Cutoff |
| --- | --- | --- | --- |
| dask | 2024-01-08 | 77 | 42 |
| dask | 2024-01-15 | 75 | 42 |
| dask | 2024-01-29 | 45 | 42 |
| dask | 2024-03-04 | 43 | 42 |
| plotly.py | 2024-10-21 | 98 | 87 |
| scikit-learn | 2025-10-06 | 83 | 54 |

**I kept them.** They look like real bursts of work, like release prep or big refactors, and bots are already flagged separately with `is_bot`. The 4 dask weeks all come early in 2024, so dask was busier at the start of the window. This shows up as its negative commit trend in Task 5.

The full lists are in `logs/task4_validate.log`.

### Summary statistics (in hours)

I used medians and the 90th percentile (p90) instead of averages because a few very slow PRs would pull an average way up.

| Repo | Median first review | P90 first review | Median merge | P90 merge | Commits per week | Releases per year |
| --- | --- | --- | --- | --- | --- | --- |
| dask/dask | 12.3 | 211.5 | 12.3 | 216.8 | 9.3 | 15.5 |
| plotly/plotly.py | 16.1 | 693.2 | 40.6 | 1,130.2 | 19.0 | 10.2 |
| scikit-learn/scikit-learn | 13.1 | 275.4 | 36.6 | 838.1 | 22.7 | 5.3 |

The p90 numbers are 10 to 40 times bigger than the medians, which shows a few PRs take far longer than most. dask is the fastest: even its slowest 10% of PRs merge within about 9 days (216.8 hours), while plotly.py's take over 47 days. dask also has the fewest commits per week but the most releases per year, which suggests a smaller team that releases often.

## Task 5: Health score and ranking

### Metrics

All metrics come from `mart_health_inputs`, so no durations are recalculated in Python. Each one is a percentage, median, rate or trend instead of a raw count. scikit-learn has about 8 times as many PRs as plotly.py, so raw counts would let it win just by being big.

| Dimension | Metric | What it measures | Better when |
| --- | --- | --- | --- |
| Responsiveness | `median_hours_to_first_review` | Median hours until a PR gets its first review from someone other than the author or a bot | Lower |
| Responsiveness | `pct_reviewed_within_7d` | Share of PRs (at least 7 days old) reviewed within 7 days | Higher |
| Responsiveness | `pct_merged_with_approval` | Share of merged PRs that were approved by someone other than the author or a bot | Higher |
| Throughput | `merge_rate` | Merged PRs ÷ (merged + closed without merging) | Higher |
| Throughput | `median_hours_to_merge` | Median hours from opening a PR to merging it | Lower |
| Activity | `commit_trend` | Slope of monthly commits over complete months (`regr_slope`), divided by the repo's average monthly commits | Higher |
| Backlog | `pct_open_stale` | Share of open PRs with no activity in 180+ days | Lower |
| Release cadence | `releases_per_year` | Number of releases per year | Higher |
| Release cadence | `release_gap_cv` | How uneven the time between releases is: standard deviation ÷ mean (lower = more regular) | Lower |

`commit_trend` is the **trend metric**. It shows whether activity is growing or shrinking, not just how much there is. The current, unfinished month is left out so it doesn't look like a drop. I divide the slope by the repo's average month because "+5 commits per month" means a lot for a small project and very little for a big one. dask's value of −0.075 means its commits are falling by about 7.5% of a typical month, every month.

**Metrics I left out on purpose:** `commits_per_week` and `avg_monthly_contributors` are in the mart and used in Task 4 and Task 6, but I didn't score them because they mostly measure how *big* a project is, not how healthy it is. Stars and forks measure popularity, so they aren't used either.

### How the score is calculated

1. **Put metrics on the same scale.** Each metric is turned into a z-score: (repo's value − average of the 3 repos) ÷ standard deviation. Without this, `median_hours_to_merge` (around 12 to 40) would drown out `merge_rate` (around 0.7 to 0.9). For metrics where lower is better, the z-score is multiplied by −1, so a higher z-score always means healthier. If a metric were missing for a repo, it's logged as a warning and scored as average (0) instead of crashing.
2. **Score each dimension.** Each dimension's score is the average of its metrics' z-scores. Averaging means responsiveness (3 metrics) doesn't count 3 times as much as activity (1 metric). Only the weights decide how much each dimension matters.
3. **Combine them.** The final score adds up the dimension scores, each multiplied by its weight (set in `WEIGHTS` in `pipeline/score.py`; they add up to 1):

| Dimension | Weight | Why |
| --- | --- | --- |
| Responsiveness | **0.30** | Quick, real reviews are the clearest sign that maintainers are paying attention. A contributor who waits weeks for a first review often gives up. It also has 3 metrics, so it's the best-measured dimension. |
| Throughput | **0.25** | Shows whether contributions actually get merged, and how fast. A healthy community turns contributions into shipped code. |
| Activity | **0.15** | Shows whether development is growing or slowing down. It counts less because it's only one metric, and a short burst of work early in the window (like dask's early-2024 weeks that Task 4 flagged) can make the trend look worse than the project really is. |
| Backlog | **0.15** | A pile of abandoned PRs shows a team that can't keep up. It counts less because some projects leave PRs open on purpose for long-term ideas. |
| Release cadence | **0.15** | Regular releases get the work to users. It counts less because some big projects release less often on purpose to stay stable, so fewer releases doesn't always mean less healthy. |

Responsiveness and throughput get 55% of the weight together because they're about what contributors actually experience. The other three are useful, but they depend more on a project's size and its own choices.

### Ranking

This is from the latest run. It's printed, saved in `logs/task5_score.log` and saved to the `health_scores` table in `packages.duckdb` (one row per repo with the subscores, score, rank and a `scored_at` time).

| Rank | Repo | Responsiveness | Throughput | Activity | Backlog | Release cadence | Score |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | dask/dask | -0.349 | **1.300** | -1.413 | 0.260 | -0.085 | **0.035** |
| 2 | plotly/plotly.py | -0.623 | -0.406 | **0.748** | **1.074** | **0.283** | **0.027** |
| 3 | scikit-learn/scikit-learn | **0.972** | -0.894 | 0.666 | -1.334 | -0.198 | **-0.062** |

Bold subscores are the best repo in each dimension.

**What this means:** the top two are almost tied, and each repo is healthy in a different way.
- **dask** is best at **throughput**. It merges PRs the fastest (median 12.3 hours, about 3 times faster than the others) and merges the highest share of them (87%). It also releases the most often. But its **activity** is the weakest: commits are going down, and it had no commits at all in October 2026. It also has the lowest share of merges with an approval (76%) and the least regular releases.
- **plotly.py** has the best **backlog** (the fewest old open PRs) and the best release cadence and commit trend. But it's the slowest to respond: the median first review takes 16.1 hours and the median merge takes 40.6 hours.
- **scikit-learn** is by far the most **responsive**: 64% of PRs are reviewed within a week, and almost 99% of merged PRs are approved. But it has the most old open PRs (34%), the lowest merge rate (69%) and the fewest releases (5.3 per year). This fits a big, careful project that turns down more PRs and releases on a slower, planned schedule.

### How much the ranking depends on the weights

No repo wins every dimension. Each one is best in at least one and worst in at least one, so the weights matter. I tested equal weights (20% each) on the same subscores:

| Weights | 1st | 2nd | 3rd |
| --- | --- | --- | --- |
| Mine (30/25/15/15/15) | dask (0.035) | plotly.py (0.027) | scikit-learn (−0.062) |
| Equal (20% each) | plotly.py (0.215) | dask (−0.057) | scikit-learn (−0.158) |

**scikit-learn ranks last both ways, so that result is solid.** The order of dask and plotly.py depends on how much responsiveness and throughput count. My weights reward dask's fast merging. Equal weights give more credit to plotly.py's small backlog and steady releases.

**Why the scores are close to zero:** z-scores across 3 repos always average to 0, so the scores always land on both sides of zero. A score only means "healthier or less healthy than the average of these 3 repos," not an absolute grade.

## Task 6: Plots

All three plots use the same color for each repo: scikit-learn blue, dask orange and plotly.py green. Colors are tied to the repo, not its rank. Hours are shown on a log scale because a few very slow months would squash everything else. The plots read from the dbt marts and the `health_scores` table, so nothing is recalculated in Python.

**1. Dimension profile** (`plots/1_dimension_profile.png`)

![Dimension profile](plots/1_dimension_profile.png)

There's one panel per repo, ordered from healthiest to least healthy and labeled with rank and score. Each bar shows how the repo did on one dimension. The line at 0 is the average of the 3 repos: bars to the right are healthier than average. All panels use the same scale so they can be compared directly.
- **dask:** strongest on throughput (+1.30) and weakest on activity (−1.41).
- **scikit-learn:** almost the opposite. It's the only repo above average on responsiveness (+0.97), but it's the worst on backlog (−1.33) and throughput (−0.89).
- **plotly.py:** above average on activity, backlog and release cadence, and below average on responsiveness and throughput.

These strengths and weaknesses mostly cancel out, which is why all three final scores are within 0.1 of each other.

**2. Monthly trends** (`plots/2_monthly_trends.png`)

![Monthly trends](plots/2_monthly_trends.png)

There are eight panels from `mart_repo_monthly` with one line per repo, from January 2024 to now: PRs opened, PRs merged, PRs closed without merging, merge ratio, median time to first review, median time to merge, commits and active PR authors. The last month is shaded gray because it isn't over yet, so its drop isn't real.
- **scikit-learn is much bigger:** it has about 100–270 PRs opened and 40–90 active authors a month. This is why the scores use percentages and medians instead of counts.
- **scikit-learn is rejecting more PRs:** PRs closed without merging went from about 20 a month in 2024 to 60–90 in 2026. So its merge ratio dropped from about 0.85 to about 0.5, which is the main reason its throughput score is low.
- **dask is slowing down:** commits fell from about 240 in January 2024 to almost none by late 2026, and its merges dropped off in the last few months. This matches its low activity score and the empty October.
- **plotly.py** had a big jump to about 250 commits a month in early 2025, and was steady otherwise.
- **Review and merge times** jump around a lot from month to month for the two smaller repos. scikit-learn's stay steadier, mostly 10–40 hours to first review.

**3. Review speed vs. merge ratio by month** (`plots/3_review_vs_merge.png`)

![Review vs merge](plots/3_review_vs_merge.png)

Each bubble is **one repo in one complete month**:
- **Left to right:** median hours to first review that month (log scale)
- **Up and down:** merge ratio that month
- **Size:** number of active PR authors
- **Color:** repo

I used one bubble per month instead of one per repo because 3 bubbles wouldn't show much. Monthly bubbles show how consistent each repo is over time. Months with no reviews or no closed PRs are left out because they have nothing to plot.

**scikit-learn's** bubbles are big and grouped close together. Its reviews take 5–30 hours almost every month, but its merge ratio ranges from about 0.9 down to about 0.43. With so many contributors, its review speed is steady, but it turns down more PRs over time.

**dask and plotly.py** have small bubbles spread across the whole chart, from under an hour to several hundred hours. With only a few authors, one slow month changes their numbers a lot. Most of their months are near the top (merge ratio 0.8–1.0), which is why both beat scikit-learn on merge rate overall.

The few bubbles in the bottom right (merge ratio under 0.2 and reviews taking days) are dask's and plotly.py's worst months, and they line up with dask's slowdown in late 2026. Overall, fast reviews don't guarantee a high merge ratio: scikit-learn reviews fast most consistently but has the lowest merge ratios.

## Problems and fixes

- **Python 3.14 was too new.** dbt and Prefect didn't work with the Codespace's default Python, so I made a `.venv` with Python 3.13.
- **"dbt not found."** When the venv wasn't activated, Task 3 couldn't find dbt and the flow failed (no data was lost). I changed `transform.py` to look for dbt next to the running Python first, and the error message now says how to fix it.
- **DuckDB 2.0 "unfinished result" error.** DuckDB 2.0 blocks a connection until a query's result is fully read. I added a small `sql()` helper that always reads the full result, and every query uses it.
- **JSON operator order in DuckDB.** `payload->'user'->>'type' = 'Bot'` was read the wrong way and caused an error. I wrapped every JSON lookup in parentheses and used the path style: `(payload->>'$.user.type') = 'Bot'`.
- **dask's empty October** stopped Task 4. I checked GitHub, confirmed it was a real quiet month and added it to `KNOWN_EMPTY_MONTHS` (see Task 4).
- **Harmless warnings.** The "nanobind leaked" messages printed when Python exits are a known DuckDB 2.0 warning and don't affect the data.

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
