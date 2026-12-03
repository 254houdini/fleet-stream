"""Sending batches to the ingest API with safe retries (ADR-0003)."""

import http.client
import random
import time
import urllib.parse
from dataclasses import dataclass
from typing import Callable, Protocol

# What the simulator does with each status (the retry contract in ADR-0003).
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


@dataclass
class Response:
    status: int
    body: bytes
    retry_after: float | None = None


class Transport(Protocol):
    def post(self, body: bytes) -> Response: ...


class HTTPTransport:
    """One keep-alive connection. Not thread-safe: give each worker thread its own."""

    def __init__(self, url: str, timeout_s: float = 10.0):
        u = urllib.parse.urlsplit(url)
        if u.scheme != "http":
            raise ValueError(f"only http:// URLs are supported, got {url!r}")
        self.host, self.port = u.hostname or "localhost", u.port or 80
        self.path = u.path or "/"
        self.timeout_s = timeout_s
        self.conn: http.client.HTTPConnection | None = None

    def post(self, body: bytes) -> Response:
        if self.conn is None:
            self.conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout_s)
        try:
            self.conn.request("POST", self.path, body=body, headers={"Content-Type": "application/json"})
            resp = self.conn.getresponse()
            data = resp.read()
        except Exception:
            self.close()  # the connection may be half-used; start a fresh one next time
            raise
        retry_after = resp.getheader("Retry-After")
        return Response(resp.status, data, float(retry_after) if retry_after and retry_after.isdigit() else None)

    def close(self) -> None:
        if self.conn is not None:
            self.conn.close()
            self.conn = None


@dataclass
class Outcome:
    result: str  # "accepted", "rejected" (4xx, not retried) or "failed" (gave up)
    attempts: int
    status: int | None = None
    detail: str = ""


class Sender:
    """Sends one batch body until it is accepted, rejected, or max_attempts is reached.

    Every attempt sends the identical bytes, so every retry carries the same event_ids. That is what
    lets the consumer dedupe a batch that was stored but whose response was lost.
    """

    def __init__(
        self,
        transport: Transport,
        max_attempts: int = 10,
        base_delay_s: float = 0.1,
        max_delay_s: float = 5.0,
        sleep: Callable[[float], None] = time.sleep,
        rng: random.Random | None = None,
        should_stop: Callable[[], bool] = lambda: False,
    ):
        self.transport = transport
        self.max_attempts = max_attempts
        self.base_delay_s = base_delay_s
        self.max_delay_s = max_delay_s
        self.sleep = sleep
        self.rng = rng or random.Random()
        self.should_stop = should_stop

    def backoff(self, attempt: int, retry_after: float | None) -> float:
        """0.1 s, 0.2 s, 0.4 s ... capped, plus up to the same again at random, so that many clients
        don't all retry at the same instant after an outage. Never less than Retry-After."""
        delay = min(self.max_delay_s, self.base_delay_s * 2 ** (attempt - 1))
        delay += self.rng.uniform(0, delay)
        return max(delay, retry_after or 0.0)

    def send(self, body: bytes) -> Outcome:
        last = ""
        for attempt in range(1, self.max_attempts + 1):
            retry_after = None
            try:
                resp = self.transport.post(body)
            except (OSError, http.client.HTTPException) as e:  # connection refused, reset, timeout
                last = f"{type(e).__name__}: {e}"
                status = None
            else:
                status = resp.status
                if 200 <= status < 300:
                    return Outcome("accepted", attempt, status)
                if status not in RETRYABLE_STATUS:
                    # 400, 413, 415: the same request will fail the same way.
                    return Outcome("rejected", attempt, status, resp.body.decode(errors="replace")[:2000])
                last = f"HTTP {status}"
                retry_after = resp.retry_after

            if attempt == self.max_attempts or self.should_stop():
                return Outcome("failed", attempt, status, last)
            self.sleep(self.backoff(attempt, retry_after))
        return Outcome("failed", self.max_attempts, None, last)
