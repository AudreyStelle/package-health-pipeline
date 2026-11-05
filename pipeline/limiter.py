"""One shared rate limiter + API odometer for every thread in a flow run.

When repos are fetched in parallel, they all spend the same hourly budget,
so the budget is tracked in one place and guarded by a lock.
"""
import threading
import time


class SharedLimiter:
    def __init__(self, floor=50, pad=5):
        self._lock = threading.Lock()
        self.floor = floor       # sleep once this many requests (or points) are left
        self.pad = pad           # extra seconds to sleep past the reset time
        self.remaining = None    # unknown until the first response
        self.reset_at = 0.0      # epoch seconds when the budget resets
        self.count = 0           # API odometer: requests sent this flow run

    # A deployment run copies (pickles) the flow into a new process, and a lock
    # can't be pickled. Skip it when copying and make a fresh one on the other side.
    def __getstate__(self):
        state = self.__dict__.copy()
        del state["_lock"]
        return state

    def __setstate__(self, state):
        self.__dict__.update(state)
        self._lock = threading.Lock()

    def start_run(self):
        with self._lock:
            self.count = 0

    def acquire(self, log):
        """Blocks until it's safe to send one request, then reserves it."""
        while True:
            with self._lock:
                now = time.time()
                if self.reset_at and now >= self.reset_at:
                    self.remaining = None            # new window: wait for fresh numbers
                if self.remaining is None or self.remaining > self.floor:
                    if self.remaining is not None:
                        self.remaining -= 1          # reserve it so other threads see it
                    self.count += 1
                    return
                wait = self.reset_at - now + self.pad
                left = self.remaining
            log.warning(f"Rate limit: {left} requests left, sleeping {wait / 60:.1f} min until reset")
            time.sleep(wait)                         # sleep outside the lock

    def update(self, remaining, reset_at):
        """Records what GitHub says is left, keeping the lowest value within one window."""
        with self._lock:
            if reset_at > self.reset_at + 1:         # a newer window started
                self.remaining, self.reset_at = remaining, reset_at
            elif self.remaining is None or remaining < self.remaining:
                self.remaining = remaining

    def update_from_headers(self, headers):
        rem, reset = headers.get("X-RateLimit-Remaining"), headers.get("X-RateLimit-Reset")
        if rem is not None and reset is not None:
            self.update(int(rem), float(reset))


REST = SharedLimiter()      # REST API: 5,000 requests/hour
GRAPHQL = SharedLimiter()   # GraphQL API: separate 5,000 points/hour
