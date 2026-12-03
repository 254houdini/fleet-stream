"""Command line: py -m fleet_sim --help (run from simulator/)."""

import argparse
import os
from pathlib import Path

from fleet_sim.runner import Config, Runner


def load_dotenv(*paths: Path) -> None:
    """Load KEY=VALUE lines into os.environ without overriding what is already set."""
    for path in paths:
        if not path.is_file():
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = (s.strip() for s in line.split("=", 1))
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            os.environ.setdefault(key, value)


def parse_args(argv: list[str] | None = None) -> Config:
    load_dotenv(Path(".env"), Path("..") / ".env")
    env = os.environ.get

    p = argparse.ArgumentParser(prog="fleet_sim", description="Simulate vehicles around Nairobi sending GPS pings.")
    p.add_argument("--vehicles", type=int, default=int(env("SIM_VEHICLES", "1000")))
    p.add_argument("--first-vehicle", type=int, default=1,
                   help="number of the first vehicle (veh-0001); use different ranges for parallel simulators")
    p.add_argument("--rate", type=float, default=float(env("SIM_RATE", "1")), help="pings per second per vehicle")
    p.add_argument("--batch-size", type=int, default=int(env("SIM_BATCH_SIZE", "500")))
    p.add_argument("--workers", type=int, default=int(env("SIM_WORKERS", "4")), help="concurrent HTTP connections")
    stop = p.add_mutually_exclusive_group()
    stop.add_argument("--count", type=int, help="stop after this many pings")
    stop.add_argument("--duration", type=float, help="stop after this many seconds")
    p.add_argument("--ingest-url", default=env("SIM_INGEST_URL", "http://localhost:8080/pings"))
    p.add_argument("--seed", type=int, help="random seed, to repeat a run exactly")
    p.add_argument("--ack-log", help="append the event_id of every accepted ping to this file")
    p.add_argument("--max-attempts", type=int, default=10, help="send attempts per batch before giving up")
    p.add_argument("--dry-run", action="store_true", help="print pings as JSON lines; send nothing")
    a = p.parse_args(argv)

    if a.vehicles < 1 or a.rate <= 0 or not 1 <= a.batch_size <= 500 or a.workers < 1:
        p.error("need --vehicles >= 1, --rate > 0, 1 <= --batch-size <= 500 (the API maximum), --workers >= 1")
    return Config(vehicles=a.vehicles, first_vehicle=a.first_vehicle, rate=a.rate, batch_size=a.batch_size,
                  workers=a.workers, count=a.count, duration_s=a.duration, ingest_url=a.ingest_url, seed=a.seed,
                  ack_log=a.ack_log, dry_run=a.dry_run, max_attempts=a.max_attempts)


def main(argv: list[str] | None = None) -> int:
    cfg = parse_args(argv)
    stats = Runner(cfg).run()
    return 0 if stats.failed == 0 and stats.rejected == 0 else 1
