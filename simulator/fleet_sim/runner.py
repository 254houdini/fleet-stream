"""Paced simulation: vehicles emit pings at a target rate, batched and sent by a small thread pool."""

import heapq
import json
import os
import queue
import random
import sys
import threading
import time
from dataclasses import dataclass, field
from typing import IO, Callable

from fleet_sim.pings import build_ping, encode_batch, now_utc
from fleet_sim.sender import HTTPTransport, Outcome, Sender
from fleet_sim.vehicle import Vehicle

FLUSH_AFTER_S = 0.05  # send a partial batch after 50 ms, so low rates still have low latency
REPORT_EVERY_S = 5.0


@dataclass
class Config:
    vehicles: int = 1000
    first_vehicle: int = 1
    rate: float = 1.0  # pings per second per vehicle
    batch_size: int = 500
    workers: int = 4
    count: int | None = None  # stop after this many pings
    duration_s: float | None = None
    ingest_url: str = "http://localhost:8080/pings"
    seed: int | None = None
    ack_log: str | None = None
    dry_run: bool = False
    max_attempts: int = 10


@dataclass
class Stats:
    lock: threading.Lock = field(default_factory=threading.Lock)
    generated: int = 0
    accepted: int = 0
    rejected: int = 0
    failed: int = 0
    retries: int = 0
    batches: int = 0

    def record(self, n: int, outcome: Outcome) -> None:
        with self.lock:
            self.batches += 1
            self.retries += outcome.attempts - 1
            if outcome.result == "accepted":
                self.accepted += n
            elif outcome.result == "rejected":
                self.rejected += n
            else:
                self.failed += n


class AckLog:
    """Appends accepted event_ids, one per line. This file is what the crash test checks against."""

    def __init__(self, path: str | None):
        self.f: IO[str] | None = None
        if path:
            # Create the folder too: `--ack-log ../tmp/acks.txt` must work in a fresh clone.
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
            self.f = open(path, "a", encoding="utf-8", newline="\n")
        self.lock = threading.Lock()

    def write(self, ids: list[str]) -> None:
        if self.f is None:
            return
        with self.lock:
            self.f.write("\n".join(ids) + "\n")
            self.f.flush()

    def close(self) -> None:
        if self.f is not None:
            self.f.close()


def make_vehicles(cfg: Config, rng: random.Random) -> list[Vehicle]:
    return [Vehicle.new(f"veh-{cfg.first_vehicle + i:04d}", rng) for i in range(cfg.vehicles)]


class Runner:
    def __init__(self, cfg: Config, out: IO[str] = sys.stdout, log: IO[str] = sys.stderr,
                 sender_factory: Callable[[], Sender] | None = None):
        self.cfg = cfg
        self.out, self.log = out, log
        self.rng = random.Random(cfg.seed)
        self.vehicles = make_vehicles(cfg, self.rng)
        self.stats = Stats()
        self.stop = threading.Event()
        self.ack = AckLog(cfg.ack_log)
        self.work: queue.Queue[tuple[bytes, list[str]] | None] = queue.Queue(maxsize=max(2, cfg.workers * 2))
        self.sender_factory = sender_factory or (lambda: Sender(
            HTTPTransport(cfg.ingest_url), max_attempts=cfg.max_attempts, should_stop=self.stop.is_set))

    # --- workers -------------------------------------------------------------------------------
    def _worker(self) -> None:
        sender = self.sender_factory()
        while True:
            item = self.work.get()
            if item is None:
                return
            body, ids = item
            outcome = sender.send(body)
            self.stats.record(len(ids), outcome)
            if outcome.result == "accepted":
                self.ack.write(ids)
            elif outcome.result == "rejected":
                print(f"batch rejected (HTTP {outcome.status}), not retrying: {outcome.detail}", file=self.log)
            else:
                print(f"batch failed after {outcome.attempts} attempts: {outcome.detail}", file=self.log)

    def _flush(self, batch: list[dict]) -> None:
        if not batch:
            return
        if self.cfg.dry_run:
            for p in batch:
                print(json.dumps(p, allow_nan=False), file=self.out)
            self.stats.accepted += len(batch)
            return
        self.work.put((encode_batch(batch), [p["event_id"] for p in batch]))  # blocks when workers lag

    # --- main loop -----------------------------------------------------------------------------
    def run(self) -> Stats:
        cfg = self.cfg
        threads = [] if cfg.dry_run else [threading.Thread(target=self._worker, daemon=True) for _ in range(cfg.workers)]
        for t in threads:
            t.start()

        period = 1.0 / cfg.rate
        start = time.monotonic()
        # Spread first pings over one period, so vehicles don't all report in the same instant.
        due = [(start + period * i / len(self.vehicles), i) for i in range(len(self.vehicles))]
        heapq.heapify(due)
        last_step = [start] * len(self.vehicles)

        batch: list[dict] = []
        batch_started = start
        next_report = start + REPORT_EVERY_S
        last_report = (start, 0)
        try:
            while not self.stop.is_set():
                now = time.monotonic()
                if cfg.duration_s is not None and now - start >= cfg.duration_s:
                    break
                if cfg.count is not None and self.stats.generated >= cfg.count:
                    break

                while due and due[0][0] <= now:
                    if cfg.count is not None and self.stats.generated >= cfg.count:
                        break
                    t_due, i = heapq.heappop(due)
                    v = self.vehicles[i]
                    v.step(now - last_step[i], self.rng)
                    last_step[i] = now
                    if not batch:
                        batch_started = now
                    batch.append(build_ping(v, now_utc()))
                    self.stats.generated += 1
                    # If we fell more than a second behind, don't burst to catch up: the rate line shows it.
                    heapq.heappush(due, (t_due + period if t_due + period > now - 1 else now + period, i))
                    if len(batch) >= cfg.batch_size:
                        self._flush(batch)
                        batch = []

                if batch and now - batch_started >= FLUSH_AFTER_S:
                    self._flush(batch)
                    batch = []

                if now >= next_report:
                    t0, a0 = last_report
                    with self.stats.lock:
                        s = self.stats
                        acc = s.accepted
                        line = (f"sent={s.generated} accepted={s.accepted} retried={s.retries} "
                                f"rejected={s.rejected} failed={s.failed} rate={(acc - a0) / (now - t0):.0f}/s")
                    print(line, file=self.log, flush=True)
                    last_report = (now, acc)
                    next_report = now + REPORT_EVERY_S

                wake = min(due[0][0] if due else now + 0.05, batch_started + FLUSH_AFTER_S if batch else now + 0.05)
                if wake > now:
                    time.sleep(min(wake - now, 0.05))
        except KeyboardInterrupt:
            print("stopping: finishing in-flight batches (Ctrl+C again to force)", file=self.log, flush=True)
        finally:
            self._flush(batch)
            for _ in threads:
                self.work.put(None)
            for t in threads:
                t.join()
            self.ack.close()

        s = self.stats
        elapsed = time.monotonic() - start
        print(f"done in {elapsed:.1f}s: generated={s.generated} accepted={s.accepted} rejected={s.rejected} "
              f"failed={s.failed} retries={s.retries} batches={s.batches} "
              f"avg_rate={s.accepted / elapsed if elapsed else 0:.0f}/s", file=self.log, flush=True)
        return s
