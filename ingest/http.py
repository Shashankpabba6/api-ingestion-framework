"""HTTP client with the boring-but-essential bits: rate limiting, retries with exponential
backoff + jitter, and respecting Retry-After on 429/503."""
from __future__ import annotations

import logging
import random
import time
from email.utils import parsedate_to_datetime

import httpx

log = logging.getLogger(__name__)

RETRYABLE = {429, 500, 502, 503, 504}


class TokenBucket:
    def __init__(self, rate: float, burst: int | None = None, clock=time.monotonic, sleep=time.sleep):
        self.rate = rate
        self.capacity = burst or max(1, int(rate))
        self.tokens = float(self.capacity)
        self.clock, self.sleep = clock, sleep
        self.last = clock()

    def acquire(self):
        while True:
            now = self.clock()
            self.tokens = min(self.capacity, self.tokens + (now - self.last) * self.rate)
            self.last = now
            if self.tokens >= 1:
                self.tokens -= 1
                return
            self.sleep((1 - self.tokens) / self.rate)


def retry_after_seconds(resp: httpx.Response) -> float | None:
    v = resp.headers.get("Retry-After")
    if not v:
        return None
    try:
        return max(0.0, float(v))
    except ValueError:
        try:
            return max(0.0, parsedate_to_datetime(v).timestamp() - time.time())
        except (TypeError, ValueError):
            return None


class ApiClient:
    def __init__(self, base_url: str, headers: dict | None = None, timeout: float = 15, max_retries: int = 5,
                 rps: float = 10, transport: httpx.BaseTransport | None = None, sleep=time.sleep,
                 backoff_base: float = 0.5, backoff_cap: float = 30):
        self.client = httpx.Client(base_url=base_url, headers=headers or {}, timeout=timeout, transport=transport)
        self.max_retries = max_retries
        self.bucket = TokenBucket(rps, sleep=sleep)
        self.sleep = sleep
        self.backoff_base, self.backoff_cap = backoff_base, backoff_cap
        self.stats = {"requests": 0, "retries": 0, "throttled": 0}

    def get(self, path: str, params: dict | None = None) -> httpx.Response:
        attempt = 0
        while True:
            self.bucket.acquire()
            self.stats["requests"] += 1
            try:
                resp = self.client.get(path, params=params)
            except (httpx.TransportError,) as e:
                resp, err = None, e
            else:
                err = None
                if resp.status_code < 400:
                    return resp
                if resp.status_code not in RETRYABLE:
                    resp.raise_for_status()

            attempt += 1
            if attempt > self.max_retries:
                if resp is not None:
                    resp.raise_for_status()
                raise err  # type: ignore[misc]
            wait = retry_after_seconds(resp) if resp is not None else None
            if resp is not None and resp.status_code == 429:
                self.stats["throttled"] += 1
            if wait is None:
                # full jitter (AWS architecture blog) - avoids synchronized retry storms
                wait = random.uniform(0, min(self.backoff_cap, self.backoff_base * 2 ** attempt))
            self.stats["retries"] += 1
            log.warning("GET %s -> %s, retry %d in %.2fs", path, resp.status_code if resp is not None else err, attempt, wait)
            self.sleep(wait)

    def close(self):
        self.client.close()
