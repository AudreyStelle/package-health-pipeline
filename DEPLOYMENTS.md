# Scheduled deployment

The flow `jtr6rd-package-health-flow` is deployed as `monthly-incremental` with a monthly
schedule: 06:00 UTC on the 28th (cron `0 6 28 * *`). After the first full run, each scheduled
run is incremental: it only requests records updated since the `_load_state` watermarks.

## Deployment command

    source .venv/bin/activate
    prefect profile use uvasds
    python deploy.py

`deploy.py` calls `package_health.serve(name="monthly-incremental", cron="0 6 28 * *")`, which
registers the deployment and its schedule on the class Prefect server and runs it while the
process is up. The GitHub token comes from the GH_PAT Codespaces secret.

## Manual run

- Flow run: spectacular-rat
- Started: 2026-11-05 00:09 UTC
- Triggered with: prefect deployment run 'jtr6rd-package-health-flow/monthly-incremental'
- Result: all 6 tasks Completed

Log:

    00:09:19 | Fetched 3 repos concurrently in 3.6s
    00:09:19 | Task 1 finished: 11 API requests this run (7 REST, 4 GraphQL)
    00:09:19 | Task 2 finished: everything in data/raw is loaded, created data/raw/_LOADED
    00:09:32 | Task 3 finished: every dbt model and test passed
    00:09:33 | Task 4 finished
    00:09:33 | Task 5 finished: wrote 3 rows to health_scores in packages.duckdb
    00:09:35 | Task 6 finished: saved 3 plots to plots
    00:09:36 | Flow run 'spectacular-rat' - Finished in state Completed()

## Problems fixed

- Deployment runs copy (pickle) the flow into a new process, and a thread lock can't be copied,
  so the first run crashed. The shared limiter now skips its lock when copied and makes a new one.
- In the copied process, Task 1 read its own copy of the request counter and logged 0 requests.
  The code now reads the counters through the module (`limiter.REST`, `limiter.GRAPHQL`).
