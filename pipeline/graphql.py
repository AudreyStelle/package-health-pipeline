"""Pull requests + reviews from the GitHub GraphQL API (extended item).

One query returns 100 PRs with their reviews, replacing ~100 REST review calls.
The results are reshaped to look like the REST records and written to the same
landing files, so Task 2 and the dbt models don't change:
    data/raw/<owner>__<repo>/pulls/page_0001.json             (one file per GraphQL page)
    data/raw/<owner>__<repo>/reviews/<pr_number>/page_0001.json
The 5,000-point hourly budget is tracked from the rateLimit field of every response.
"""
import json
import os
import time
from datetime import datetime, timezone

import requests
from prefect import task
from prefect.cache_policies import NO_CACHE
from prefect.tasks import exponential_backoff

from pipeline.client import RetryableError, is_transient
from pipeline.config import RAW_DIR, WINDOW_START
from pipeline import limiter
from pipeline.logs import TaskLog

URL = "https://api.github.com/graphql"

REVIEW_FIELDS = "databaseId state submittedAt author { login __typename }"

PRS_QUERY = f"""
query($owner: String!, $name: String!, $cursor: String) {{
  rateLimit {{ cost remaining resetAt }}
  repository(owner: $owner, name: $name) {{
    pullRequests(first: 100, after: $cursor, orderBy: {{field: UPDATED_AT, direction: DESC}}) {{
      pageInfo {{ hasNextPage endCursor }}
      nodes {{
        number state createdAt updatedAt closedAt mergedAt
        author {{ login __typename }}
        reviews(first: 50) {{
          pageInfo {{ hasNextPage endCursor }}
          nodes {{ {REVIEW_FIELDS} }}
        }}
      }}
    }}
  }}
}}"""

MORE_REVIEWS_QUERY = f"""
query($owner: String!, $name: String!, $number: Int!, $cursor: String) {{
  rateLimit {{ cost remaining resetAt }}
  repository(owner: $owner, name: $name) {{
    pullRequest(number: $number) {{
      reviews(first: 100, after: $cursor) {{
        pageInfo {{ hasNextPage endCursor }}
        nodes {{ {REVIEW_FIELDS} }}
      }}
    }}
  }}
}}"""


def post(query, variables, log):
    """Sends one GraphQL query, tracks the point budget, and sorts errors into retry or fail."""
    limiter.GRAPHQL.acquire(log)
    try:
        resp = requests.post(URL, json={"query": query, "variables": variables}, timeout=60,
                             headers={"Authorization": f"Bearer {os.environ['GH_PAT']}"})
    except requests.RequestException as e:
        raise RetryableError(f"GraphQL network error: {e}") from e
    limiter.GRAPHQL.update_from_headers(resp.headers)

    if resp.status_code in (403, 429):
        retry_after = resp.headers.get("Retry-After")
        if retry_after:
            log.warning(f"GraphQL secondary rate limit, waiting {retry_after}s")
            time.sleep(int(retry_after))
            raise RetryableError(f"GraphQL {resp.status_code} secondary rate limit")
        if resp.headers.get("X-RateLimit-Remaining") == "0":
            raise RetryableError(f"GraphQL {resp.status_code} point budget used up")
        raise RuntimeError(f"GraphQL {resp.status_code}: {resp.text[:200]}")
    if resp.status_code >= 500:
        raise RetryableError(f"GraphQL {resp.status_code} server error")
    if resp.status_code != 200:
        raise RuntimeError(f"GraphQL {resp.status_code}: {resp.text[:200]}")
    try:
        body = resp.json()
    except ValueError as e:
        raise RetryableError(f"Could not parse GraphQL JSON: {e}") from e

    errors = body.get("errors") or []
    if any(e.get("type") == "RATE_LIMITED" for e in errors):
        raise RetryableError("GraphQL point budget used up")
    if errors:
        raise RuntimeError(f"GraphQL errors: {errors}")

    rl = body["data"]["rateLimit"]
    reset = datetime.fromisoformat(rl["resetAt"].replace("Z", "+00:00")).timestamp()
    limiter.GRAPHQL.update(rl["remaining"], reset)
    return body["data"]


# --- reshape GraphQL records into the REST fields that load.py and the staging models read ---

def rest_user(author):
    if author is None:                              # deleted account
        return None
    return {"login": author["login"], "type": "Bot" if author["__typename"] == "Bot" else "User"}


def rest_pr(node):
    return {"number": node["number"],
            "state": "open" if node["state"] == "OPEN" else "closed",   # MERGED -> closed, like REST
            "user": rest_user(node["author"]),
            "created_at": node["createdAt"], "updated_at": node["updatedAt"],
            "closed_at": node["closedAt"], "merged_at": node["mergedAt"]}


def rest_review(review, repo, number):
    return {"id": review["databaseId"],             # the same id the REST API returns
            "state": review["state"], "submitted_at": review["submittedAt"],
            "user": rest_user(review["author"]),
            "pull_request_url": f"https://api.github.com/repos/{repo}/pulls/{number}"}


def write_page(path, repo, endpoint, page, data, next_cursor):
    """Writes to a temp file first, then renames it, so a crash never leaves a half-written page."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps({
        "repo": repo, "endpoint": endpoint, "url": URL, "page": page,
        "fetched_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "next_url": None, "next_cursor": next_cursor, "data": data,
    }))
    os.replace(tmp, path)


def resume_point(folder):
    """Returns (pages on disk, cursor to continue from, finished?, PRs on disk)."""
    page, cursor, done, total = 0, None, False, 0
    while (path := folder / f"page_{page + 1:04d}.json").exists():
        try:
            saved = json.loads(path.read_text())
        except json.JSONDecodeError:
            path.unlink()                           # broken page: fetch it again
            break
        page, cursor, total = page + 1, saved.get("next_cursor"), total + len(saved["data"])
        done = cursor is None
    return page, cursor, done, total


def all_reviews(node, owner, name, log):
    """The PR's reviews, fetching more pages for the rare PR with over 50 reviews."""
    reviews, info = list(node["reviews"]["nodes"]), node["reviews"]["pageInfo"]
    while info["hasNextPage"]:
        data = post(MORE_REVIEWS_QUERY, {"owner": owner, "name": name, "number": node["number"],
                                         "cursor": info["endCursor"]}, log)
        conn = data["repository"]["pullRequest"]["reviews"]
        reviews += conn["nodes"]
        info = conn["pageInfo"]
    return [r for r in reviews if r["databaseId"] is not None]


@task(retries=4, retry_delay_seconds=exponential_backoff(backoff_factor=10),
      retry_condition_fn=is_transient, cache_policy=NO_CACHE)
def fetch_prs_graphql(repo, cutoff):
    """PRs newest-updated first plus their reviews, stopping once a page passes the cutoff."""
    log = TaskLog("task1_extract")
    owner, name = repo.split("/")
    base = RAW_DIR / repo.replace("/", "__")
    page, cursor, done, total = resume_point(base / "pulls")
    if page and not done:
        log.info(f"{repo} pulls (GraphQL): resuming after {page} pages already on disk")
    n_reviews, n_prs_reviewed = 0, 0

    while not done:
        data = post(PRS_QUERY, {"owner": owner, "name": name, "cursor": cursor}, log)
        conn = data["repository"]["pullRequests"]
        nodes = conn["nodes"]

        # reviews first, then the PR page: after a crash in between, the page is just fetched again
        for node in nodes:
            if node["createdAt"] < WINDOW_START:
                continue                            # reviews only for PRs created in the window
            reviews = all_reviews(node, owner, name, log)
            write_page(base / "reviews" / str(node["number"]) / "page_0001.json", repo, "reviews", 1,
                       [rest_review(r, repo, node["number"]) for r in reviews], None)
            n_reviews += len(reviews)
            n_prs_reviewed += 1

        page += 1
        past_cutoff = not nodes or nodes[-1]["updatedAt"] < cutoff
        cursor = conn["pageInfo"]["endCursor"] if conn["pageInfo"]["hasNextPage"] and not past_cutoff else None
        write_page(base / "pulls" / f"page_{page:04d}.json", repo, "pulls", page,
                   [rest_pr(n) for n in nodes], cursor)
        total += len(nodes)
        done = cursor is None

    log.info(f"{repo} pulls: {total} records on disk")
    log.info(f"{repo} reviews: {n_reviews} records fetched from {n_prs_reviewed} PRs (GraphQL), "
             f"{limiter.GRAPHQL.remaining} GraphQL points left")
    return total
