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
| `main.py` | The Prefect flow. It runs the six tasks in order. |
| `pipeline/extract.py` | Task 1: downloads data from GitHub and saves it as JSON files |
| `pipeline/load.py` | Task 2: loads the JSON files into DuckDB |
| `pipeline/transform.py` | Task 3: runs `dbt build` |
| `pipeline/validate.py` | Task 4: checks that no data was lost, finds outliers and prints summary statistics |
| `pipeline/score.py` | Task 5: calculates the health scores and ranks the repos |
| `pipeline/plots.py` | Task 6: makes the three plots |
| `models/`, `tests/`, `dbt_project.yml`, `profiles.yml` | The dbt project (models and tests) |
| `plots/` | The saved plots |
| `data/`, `logs/`, `packages.duckdb`, `target/` | Created when the flow runs. These are in `.gitignore`, so they are not committed. |

## How to set up and run

```bash
python3.13 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
export GH_PAT=<your GitHub personal access token>
python main.py
```

- **Your GitHub token:** the code reads it from the `GH_PAT` environment variable. It is never saved in the code or in the repo. If `GH_PAT` isn't set, Task 1 stops right away with an error message.
- **Optional settings:** `pipeline/config.py` reads `DP2_REPOS` (which repos to use), `DP2_START` (the start date) and `DP2_SANDBOX` (the project folder). You don't need to change any of them.
- **Logs:** each task writes to the Prefect logger and to its own log file in `logs/` (for example, `logs/task1_extract.log`). dbt's log is saved in `logs/` too.

**How long it takes**

| Run | What happens | Time | API requests |
| --- | --- | --- | --- |
| First run | Downloads everything since 2024, including one review request for every PR (7,067 PRs). That's more than GitHub's limit of 5,000 requests per hour, so the flow has to wait for the limit to reset. | About **1.5 hours** (about 45 minutes of downloading plus one 35-minute wait) | About **7,200** |
| Later runs | Only downloads what changed since the last run | About **2–3 minutes** | About **300–400** |

My first run was stopped and restarted twice (see below), so no single log line shows its total request count. The 7,200 is the sum of the review requests and pages logged for each repo.

## Task 1: Extract

**What gets downloaded for each repo:**
- **Commits** since January 1, 2024
- **Pull requests**, newest updates first. The code stops once it reaches PRs older than 2024.
- **Reviews**, one request for every PR created since 2024
- **Releases**, all of them, since there are only a few

**How it works:**
- **Pages:** GitHub returns 100 results at a time. The code follows the "next page" link until there are no pages left, and logs how many records it got for each repo.
- **Rate limit:** after every request, the code checks how many requests are left this hour. When it's almost out, it sleeps until the limit resets.
- **Errors:** if GitHub returns an error (403, 429 or 5xx), Prefect retries the request, waiting longer each time (up to 4 tries). For 403 and 429, the code also waits as long as GitHub's `Retry-After` header says.
- **Saving:** each page is saved as its own file, like `data/raw/dask__dask/commits/page_0001.json`.

**Starting over vs. picking up where it left off:**
- **If `data/raw/_LOADED` is missing:** the last run didn't finish. The code keeps the files already downloaded, skips them and downloads only what's missing.
- **If `_LOADED` is there:** everything is already in the database. The code deletes `data/raw/` and downloads only what changed since the last run.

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

When I restarted it, the code saw there was no `_LOADED` file, so it kept what was already downloaded. It skipped the first 1,750 PRs in about 2 seconds (downloading them the first time took about 12 minutes), then kept going from PR 1,751:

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

Later in that run, the code hit the rate limit and went to sleep. It was stopped again while sleeping, and the next run picked up the same way and finished:

```
2026-10-28 04:51:23,655 | INFO | plotly/plotly.py reviews: 250/673 PRs done
2026-10-28 04:52:03,875 | WARNING | Rate limit: 50 requests left, sleeping 34.3 min until reset
   <-- stopped here
2026-10-28 18:33:47,136 | INFO | No _LOADED marker: resuming, pages already on disk will be skipped
...
2026-10-28 18:35:22,424 | INFO | Task 1 finished: 224 API requests this run
```

**Protecting against half-saved files:** each page is first saved as `page_0001.json.tmp`, then renamed to `page_0001.json` with `os.replace` (see `pipeline/extract.py`). If the program crashes while saving, only the `.tmp` file is left, never a broken `.json` file. So any page the next run finds is complete and doesn't need to be downloaded again.

**How many records the first run got:**

| Repo | Commits | PRs downloaded | PRs since 2024 (review requests) | Reviews | Releases |
| --- | --- | --- | --- | --- | --- |
| scikit-learn/scikit-learn | 3,336 | 6,300 | 5,177 | 18,200 | 51 |
| dask/dask | 1,371 | 1,400 | 1,217 | 1,985 | 44 |
| plotly/plotly.py | 2,813 | 800 | 673 | (finished after the restart) | 109 |

## Task 2: Load

- **Tables:** there is one table per type of data: `raw_commits`, `raw_pull_requests`, `raw_pr_reviews` and `raw_releases`. Each row is one record (one commit, one PR, and so on).
- **Columns:** each table has `repo`, `id`, `updated_at`, `fetched_at`, `source_file` and `payload` (the full record from GitHub).
- **IDs:** a commit's ID is its `sha`, a PR's is its `number`, and reviews and releases use their `id`. Each row is identified by `(repo, id)`.
- **No duplicates:** rows are inserted with "insert or replace" on `(repo, id)`. If a record is already in the table, it gets updated instead of added again. Running Task 2 twice on the same files gives the same row counts, and both counts are logged.
- **Remembering where it left off:** after everything loads, the `_load_state` table saves the newest `updated_at` for each repo and data type. Then the `_LOADED` file is created. The next run uses `_load_state` to download only what's new.

### First run vs. later runs

The first run made about **7,200** requests. The later run below made only **307**: one page each of releases, commits and PRs for each repo, plus review requests for just the 297 PRs that changed. It took 93 seconds.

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

The 12 "watermarks" are the saved starting points: 3 repos × 4 types of data. Releases get downloaded again every time because there's only one page of them. Since Task 2 replaces matching rows, this doesn't create duplicates.

## Task 3: dbt models and tests

| Layer | Models |
| --- | --- |
| Staging (cleaned copies of the raw tables) | `stg_commits`, `stg_pull_requests`, `stg_pr_reviews`, `stg_releases`. Dates are converted to timestamps and only the newest copy of each record is kept. Pending reviews and draft releases are removed. |
| Facts (one row per PR or release) | `fct_pull_requests`: whether each PR was merged, closed or is still open; hours to first review, to merge and to close; whether it's stale; and whether it was approved. `fct_releases`: days since the previous release. |
| Marts (summaries) | `mart_repo_monthly`: one row per repo per month since January 2024, with 0 for months with no activity. `mart_health_inputs`: one row per repo with each metric used in the score. |

- **Bots:** a user counts as a bot if their account type is `Bot` or their username ends in `[bot]`. This is checked for PR authors, reviewers and commit authors. Commits with no linked GitHub account are not counted as bots. Reviews by bots, or by the PR's own author, don't count as a "first review" or an "approval."
- **Built-in tests:** every ID is checked to be unique and not empty. Every review must belong to a real PR, and state columns can only contain allowed values.
- **Custom tests:** no PR can be closed or merged before it was created, and no review can come before its PR was created.
- **Documentation:** `schema.yml` describes every model and column. The raw tables are listed as dbt sources.

### How open PRs are handled

PRs that are still open are **kept** and marked as open. They are never removed or given a fake close date.
- **Time to merge:** open PRs don't have a merge time, so the median time to merge only includes merged PRs.
- **Time to first review:** PRs that were never reviewed don't have a review time either, so they're left out of that median.
- **Why that's okay:** so slow or ignored PRs still count against a repo, the score also uses `pct_reviewed_within_7d`. This counts never-reviewed PRs as *not* reviewed in time. It only looks at PRs at least 7 days old, so brand-new PRs aren't counted as failures. `pct_open_stale` measures open PRs with no activity in 180+ days.

## Task 4: Validation

**Checking nothing was lost:**
- Every record in the JSON files must be in its raw table.
- Each raw table must have the same number of rows as its staging model (after the rows staging removes on purpose).
- Every repo must have commits in every complete month.
- If any check fails, the flow stops with an error.

**One exception: dask in October 2026.** dask had **zero commits in October 2026**. Its last commit before November was on September 29, which I confirmed on GitHub. This is a real quiet month, not lost data, so it's listed in `KNOWN_EMPTY_MONTHS` in `pipeline/validate.py` and logged as a warning instead of an error. Any other empty month still stops the flow.

**Outliers:**
- **Time to merge:** I flagged PRs that took more than **365 days** to merge. **I kept them** because they're real PRs that really took that long, and the scores use medians, which a few very slow PRs barely affect.
- **Weekly commits:** I flagged weeks with more commits than **Q3 + 3 × IQR** for that repo (weeks with no commits count as 0). **I kept them** because busy weeks, like release weeks, are real activity, and the activity score uses the overall trend rather than single weeks.
- The flagged records are listed in `logs/task4_validate.log`.

### Summary statistics (in hours)

I used medians and the 90th percentile (p90) instead of averages because a few very slow PRs would pull an average way up.

| Repo | Median first review | P90 first review | Median merge | P90 merge | Commits per week | Releases per year |
| --- | --- | --- | --- | --- | --- | --- |
| dask/dask | 12.3 | 211.5 | 12.3 | 216.8 | 9.3 | 15.5 |
| plotly/plotly.py | 16.1 | 693.2 | 40.6 | 1,130.2 | 19.0 | 10.2 |
| scikit-learn/scikit-learn | 13.1 | 275.4 | 36.6 | 838.1 | 22.7 | 5.3 |

The p90 numbers are much bigger than the medians, which shows a few PRs take far longer than most. dask is the fastest: even its slowest 10% of PRs merge within about 9 days (216.8 hours), while plotly.py's take over 47 days. dask also has the fewest commits per week but the most releases per year, which suggests a smaller team that releases often.

## Task 5: Health score and ranking

### Metrics

All metrics come from `mart_health_inputs`. Each one is a percentage, median, rate or trend instead of a raw count, so big projects don't win just by being big.

| Dimension | Metric | What it measures | Better when |
| --- | --- | --- | --- |
| Responsiveness | `median_hours_to_first_review` | Median hours until a PR gets its first review from someone other than the author or a bot | Lower |
| Responsiveness | `pct_reviewed_within_7d` | Share of PRs (at least 7 days old) reviewed within 7 days | Higher |
| Responsiveness | `pct_merged_with_approval` | Share of merged PRs that were approved by someone other than the author or a bot | Higher |
| Throughput | `merge_rate` | Merged PRs ÷ (merged + closed without merging) | Higher |
| Throughput | `median_hours_to_merge` | Median hours from opening a PR to merging it | Lower |
| Activity | `commit_trend` | Whether monthly commits are going up or down over time (the slope of a trend line) | Higher |
| Backlog | `pct_open_stale` | Share of open PRs with no activity in 180+ days | Lower |
| Release cadence | `releases_per_year` | Number of releases per year | Higher |
| Release cadence | `release_gap_cv` | How uneven the time between releases is (lower = more regular) | Lower |

`commit_trend` is the **trend metric**. It shows whether activity is growing or shrinking, not just how much there is.

### How the score is calculated

1. **Put metrics on the same scale.** Each metric is turned into a z-score, which shows how far above or below the average of the three repos it is. For metrics where lower is better, the sign is flipped, so a higher z-score always means healthier.
2. **Score each dimension.** Each dimension's score is the average of its metrics' z-scores.
3. **Combine them.** The final score adds up the dimension scores, each multiplied by its weight (set in `WEIGHTS` in `pipeline/score.py`; they add up to 1):

| Dimension | Weight | Why |
| --- | --- | --- |
| Responsiveness | **0.30** | The clearest sign of a healthy community. When people get quick reviews, they stay involved and keep contributing. When PRs sit ignored, people leave. It also has three metrics, so it's the most reliable. |
| Throughput | **0.25** | Shows whether people's work actually gets merged. Quick reviews don't help much if PRs rarely get merged or take weeks. |
| Activity | **0.15** | Shows whether development is growing or slowing down. It gets less weight because commit counts depend on project size and how a team works, and it's only one metric. |
| Backlog | **0.15** | A pile of old open PRs can mean maintainers are overwhelmed. But popular projects naturally get more PRs that never go anywhere, so it counts less. |
| Release cadence | **0.15** | Regular releases get updates to users. But how often to release is often a project's own choice (scikit-learn plans fewer, bigger releases), so it counts less. |

Responsiveness and throughput get 55% of the weight together because they're about what contributors actually experience. The other three are useful, but they depend more on a project's size and its own choices.

### Ranking

This is from the latest run. It's printed, saved in the logs and saved to the `health_scores` table in `packages.duckdb`.

| Rank | Repo | Responsiveness | Throughput | Activity | Backlog | Release cadence | Score |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | dask/dask | -0.349 | 1.300 | -1.413 | 0.260 | -0.085 | **0.035** |
| 2 | plotly/plotly.py | -0.623 | -0.406 | 0.748 | 1.074 | 0.283 | **0.027** |
| 3 | scikit-learn/scikit-learn | 0.972 | -0.894 | 0.666 | -1.334 | -0.198 | **-0.062** |

**What this means:** the top two are almost tied, and each repo is healthy in a different way.
- **dask** is best at **throughput**. It merges PRs the fastest (median 12.3 hours) and merges the highest share of them (87%). But its **activity** is the weakest: commits are going down, and it had no commits at all in October 2026.
- **plotly.py** has the best **backlog** (the fewest old open PRs) and the steadiest commit trend.
- **scikit-learn** is by far the most **responsive**: 64% of PRs are reviewed within a week, and almost 99% of merged PRs are approved. But it has the most old open PRs (34%) and the slowest throughput, which makes sense for a big project with careful reviews.

Because dask and plotly.py are so close, slightly different weights could switch their order.

## Task 6: Plots

Each repo has the same color in all three plots.

**1. Dimension profile** (`plots/1_dimension_profile.png`)

![Dimension profile](plots/1_dimension_profile.png)

There's one panel per repo, ordered from healthiest to least healthy and labeled with rank and score. Each bar shows how the repo did on one dimension (above 0 = better than average).
- **dask:** strongest on throughput (+1.30) and weakest on activity (−1.41).
- **scikit-learn:** almost the opposite. It's the only repo above average on responsiveness (+0.97), but it's the worst on backlog (−1.33) and throughput (−0.89).
- **plotly.py:** above average on activity, backlog and release cadence, and below average on responsiveness and throughput.

These strengths and weaknesses mostly cancel out, which is why all three final scores are within 0.1 of each other.

**2. Monthly trends** (`plots/2_monthly_trends.png`)

![Monthly trends](plots/2_monthly_trends.png)

There are eight panels from `mart_repo_monthly` with one line per repo, from January 2024 to now: PRs opened, PRs merged, PRs closed without merging, merge ratio, median time to first review, median time to merge, commits and active PR authors. The last month is shaded because it isn't over yet, so its drop isn't real.
- **scikit-learn is much bigger:** it has about 100–270 PRs opened and 40–90 active authors a month. This is why the scores use percentages and medians instead of counts.
- **scikit-learn is rejecting more PRs:** PRs closed without merging went from about 20 a month in 2024 to 60–90 in 2026. So its merge ratio dropped from about 0.85 to about 0.5, which is the main reason its throughput score is low.
- **dask is slowing down:** commits fell from about 240 in January 2024 to almost none by late 2026, and its merges dropped off in the last few months. This matches its low activity score and the empty October.
- **plotly.py** had a big jump to about 250 commits a month in early 2025, and was steady otherwise.
- **Review and merge times** jump around a lot from month to month for the two smaller repos. scikit-learn's stay steadier, mostly 10–40 hours to first review.

**3. Review speed vs. merge ratio by month** (`plots/3_review_vs_merge.png`)

![Review vs merge](plots/3_review_vs_merge.png)

Each bubble is **one repo in one month**:
- **Left to right:** median hours to first review that month (log scale)
- **Up and down:** merge ratio that month
- **Size:** number of active PR authors
- **Color:** repo

**scikit-learn's** bubbles are big and grouped close together. Its reviews take 5–30 hours almost every month, but its merge ratio ranges from about 0.9 down to about 0.43. With so many contributors, its review speed is steady, but it turns down more PRs over time.

**dask and plotly.py** have small bubbles spread across the whole chart, from under an hour to several hundred hours. With only a few authors, one slow month changes their numbers a lot. Most of their months are near the top (merge ratio 0.8–1.0), which is why both beat scikit-learn on merge rate overall.

The few bubbles in the bottom right (merge ratio under 0.2 and reviews taking days) are dask's and plotly.py's worst months, and they line up with dask's slowdown in late 2026. Overall, fast reviews don't guarantee a high merge ratio: scikit-learn reviews fast most consistently but has the lowest merge ratios.

## Extended items

| Item | Status | Notes |
| --- | --- | --- |
| API Odometer | **Done** | Task 1 counts every GitHub API request and logs the total at the end (for example, `Task 1 finished: 307 API requests this run`). |
| GraphQL ingestion | Not attempted | PRs and reviews are downloaded with the regular REST API. |
| Concurrent fetching | Not attempted | Repos are downloaded one at a time, which keeps the rate limit simple to track. |
| Scheduled deployment | Not attempted | `DEPLOYMENTS.md` still has the template instructions. |
