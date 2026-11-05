import json
import os
import shutil
import time
from datetime import datetime, timezone

import duckdb
from prefect import task, unmapped
from prefect.cache_policies import NO_CACHE
from prefect.tasks import exponential_backoff

from pipeline.client import ApiClient, is_transient
from pipeline.config import (API, CONCURRENT, DB_PATH, LOADED_MARKER, PR_SOURCE, RAW_DIR, REPOS,
                             WINDOW_START)
from pipeline.graphql import fetch_prs_graphql
from pipeline import limiter
from pipeline.logs import TaskLog


def now_utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def repo_dir(repo):
    return RAW_DIR / repo.replace("/", "__")


def write_page(path, record):
    """Writes to a temp file first, then renames it, so a crash never leaves a half-written page."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(record))
    os.replace(tmp, path)


def read_pages(folder):
    """Returns the saved pages in order, stopping at the first missing or broken file."""
    pages = []
    n = 1
    while (path := folder / f"page_{n:04d}.json").exists():
        try:
            pages.append(json.loads(path.read_text()))
        except json.JSONDecodeError:
            path.unlink()
            break
        n += 1
    return pages


def fetch_pages(client, log, folder, first_url, repo, endpoint, stop_before=None):
    """Fetches every page into folder, skipping pages already on disk. Returns the record count."""
    pages = read_pages(folder)
    count = sum(len(p["data"]) for p in pages)
    if pages and pages[-1]["next_url"] is None:
        return count
    if pages:
        log.info(f"{repo} {endpoint}: resuming after {len(pages)} pages already on disk")
    next_url = pages[-1]["next_url"] if pages else first_url
    page_num = len(pages) + 1

    while next_url:
        data, link_next = client.get(next_url, log)
        # pulls are sorted newest-updated first, so stop once we pass the cutoff
        if stop_before and data and data[-1]["updated_at"] < stop_before:
            link_next = None
        write_page(folder / f"page_{page_num:04d}.json", {
            "repo": repo,
            "endpoint": endpoint,
            "url": next_url,
            "page": page_num,
            "fetched_at": now_utc(),
            "next_url": link_next,
            "data": data,
        })
        count += len(data)
        page_num += 1
        next_url = link_next
    return count


def read_watermarks(log):
    """Reads the newest updated_at per (repo, endpoint) from _load_state, if Task 2 has run before."""
    if not DB_PATH.exists():
        return {}
    with duckdb.connect(str(DB_PATH), read_only=True) as con:
        tables = {row[0] for row in con.execute("select table_name from information_schema.tables").fetchall()}
        if "_load_state" not in tables:
            return {}
        rows = con.execute("select repo, endpoint, watermark from _load_state").fetchall()
    marks = {(repo, endpoint): mark.strftime("%Y-%m-%dT%H:%M:%SZ") for repo, endpoint, mark in rows if mark}
    log.info(f"Incremental run: using {len(marks)} watermarks from _load_state")
    return marks


@task(retries=4, retry_delay_seconds=exponential_backoff(backoff_factor=10),
      retry_condition_fn=is_transient, cache_policy=NO_CACHE)
def fetch_endpoint(client, repo, endpoint, cutoff):
    log = TaskLog("task1_extract")
    folder = repo_dir(repo) / endpoint
    if endpoint == "commits":
        count = fetch_pages(client, log, folder, f"{API}/repos/{repo}/commits?since={cutoff}&per_page=100",
                            repo, endpoint)
    elif endpoint == "pulls":
        count = fetch_pages(client, log, folder,
                            f"{API}/repos/{repo}/pulls?state=all&sort=updated&direction=desc&per_page=100",
                            repo, endpoint, stop_before=cutoff)
    else:
        count = fetch_pages(client, log, folder, f"{API}/repos/{repo}/releases?per_page=100", repo, endpoint)
    log.info(f"{repo} {endpoint}: {count} records on disk")
    return count


@task(retries=4, retry_delay_seconds=exponential_backoff(backoff_factor=10),
      retry_condition_fn=is_transient, cache_policy=NO_CACHE)
def fetch_reviews(client, repo):
    """One reviews call per PR created in the window (only new or updated PRs on an incremental run)."""
    log = TaskLog("task1_extract")
    numbers = sorted({
        pr["number"]
        for page in read_pages(repo_dir(repo) / "pulls")
        for pr in page["data"]
        if pr["created_at"] >= WINDOW_START
    })
    total = 0
    for i, number in enumerate(numbers, start=1):
        url = f"{API}/repos/{repo}/pulls/{number}/reviews?per_page=100"
        total += fetch_pages(client, log, repo_dir(repo) / "reviews" / str(number), url, repo, "reviews")
        if i % 250 == 0:
            log.info(f"{repo} reviews: {i}/{len(numbers)} PRs done")
    log.info(f"{repo} reviews: {total} records on disk from {len(numbers)} PRs")
    return total


@task(name="fetch_repo", cache_policy=NO_CACHE)
def fetch_repo(repo, watermarks):
    """All of Task 1's work for one repo. Runs in its own thread when repos are fetched concurrently."""
    log = TaskLog("task1_extract")
    # read the token here instead of passing it in, so it never shows up as a task parameter
    client = ApiClient(os.environ["GH_PAT"])   # one session per thread
    for endpoint in ["releases", "commits"]:
        fetch_endpoint(client, repo, endpoint, watermarks.get((repo, endpoint), WINDOW_START))

    # PRs + reviews: GraphQL by default, REST with DP2_PR_SOURCE=rest
    cutoff = watermarks.get((repo, "pulls"), WINDOW_START)
    t0, n0 = time.perf_counter(), limiter.REST.count + limiter.GRAPHQL.count
    if PR_SOURCE == "graphql":
        fetch_prs_graphql(repo, cutoff)
    else:
        fetch_endpoint(client, repo, "pulls", cutoff)
        fetch_reviews(client, repo)
    n = limiter.REST.count + limiter.GRAPHQL.count - n0          # exact when DP2_CONCURRENT=0
    log.info(f"{repo} PRs + reviews via {PR_SOURCE.upper()}: {n} requests in {time.perf_counter() - t0:.1f}s")


@task(name="task1_extract", cache_policy=NO_CACHE)
def extract(repos=REPOS):
    log = TaskLog("task1_extract")
    token = os.environ.get("GH_PAT")
    if not token:
        raise RuntimeError("Set the GH_PAT environment variable to a GitHub personal access token.")

    if LOADED_MARKER.exists():
        log.info("Found _LOADED: everything on disk is already in DuckDB, so starting fresh")
        shutil.rmtree(RAW_DIR)
    elif RAW_DIR.exists():
        log.info("No _LOADED marker: resuming, pages already on disk will be skipped")
    else:
        log.info("No data/raw yet: first run, fetching the full window")

    watermarks = read_watermarks(log)
    limiter.REST.start_run()
    limiter.GRAPHQL.start_run()
    t0 = time.perf_counter()
    if CONCURRENT:
        # one fetch_repo per repo, running at the same time; they share the limiters
        futures = fetch_repo.map(repos, watermarks=unmapped(watermarks))
        futures.result()                       # waits for all of them and raises if any failed
    else:
        for repo in repos:
            fetch_repo(repo, watermarks)

    mode = "concurrently" if CONCURRENT else "one at a time"
    total = limiter.REST.count + limiter.GRAPHQL.count
    log.info(f"Fetched {len(repos)} repos {mode} in {time.perf_counter() - t0:.1f}s")
    log.info(f"Task 1 finished: {total} API requests this run ({limiter.REST.count} REST, {limiter.GRAPHQL.count} GraphQL)")
    return total
