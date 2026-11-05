import time

import requests

from pipeline import limiter


class RetryableError(Exception):
    """An error worth retrying: a rate limit, a 5xx, a network problem, or a bad JSON body."""


def is_transient(task, task_run, state):
    """Tells Prefect to retry a task only when it failed with a RetryableError."""
    try:
        state.result()
    except RetryableError:
        return True
    except Exception:
        return False
    return False


class ApiClient:
    """One client per thread (requests.Session isn't thread-safe). The rate limit and
    request count live in the shared REST limiter, so every thread spends one budget."""

    def __init__(self, token):
        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        })

    @property
    def request_count(self):
        return limiter.REST.count

    def get(self, url, log):
        """Returns (data, next_url). Raises RetryableError for problems worth retrying."""
        limiter.REST.acquire(log)                       # waits here if the shared budget is nearly used up
        try:
            resp = self.session.get(url, timeout=30)
        except requests.RequestException as e:
            raise RetryableError(f"Network error on {url}: {e}") from e
        limiter.REST.update_from_headers(resp.headers)

        if resp.status_code in (403, 429):
            retry_after = resp.headers.get("Retry-After")
            if retry_after:
                log.warning(f"Secondary rate limit on {url}, waiting {retry_after}s")
                time.sleep(int(retry_after))
                raise RetryableError(f"{resp.status_code} secondary rate limit on {url}")
            if resp.headers.get("X-RateLimit-Remaining") == "0":
                raise RetryableError(f"{resp.status_code} primary rate limit on {url}")
            raise RuntimeError(f"{resp.status_code} on {url}: {resp.text[:200]}")
        if resp.status_code >= 500:
            raise RetryableError(f"{resp.status_code} server error on {url}")
        if resp.status_code != 200:
            raise RuntimeError(f"{resp.status_code} on {url}: {resp.text[:200]}")

        try:
            data = resp.json()
        except ValueError as e:
            raise RetryableError(f"Could not parse JSON from {url}: {e}") from e
        return data, resp.links.get("next", {}).get("url")