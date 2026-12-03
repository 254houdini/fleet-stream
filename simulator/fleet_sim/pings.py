"""Ping building: the Python side of the contract in internal/ping/testdata/ping_v1.json."""

import json
import uuid
from datetime import UTC, datetime

from fleet_sim.vehicle import Vehicle

SCHEMA_VERSION = 1


def build_ping(v: Vehicle, recorded_at: datetime) -> dict:
    """One ping. event_id is created here, once, and reused on every retry (ADR-0002)."""
    if recorded_at.tzinfo is None:
        raise ValueError("recorded_at must be timezone-aware (Go rejects timestamps without an offset)")
    heading = round(v.heading, 1)
    if heading >= 360.0:  # 359.96 rounds to 360.0, which is out of range
        heading = 0.0
    return {
        "v": SCHEMA_VERSION,
        "event_id": str(uuid.uuid7()),
        "vehicle_id": v.vehicle_id,
        "recorded_at": recorded_at.astimezone(UTC).isoformat(timespec="microseconds"),
        "lat": round(v.lat, 6),  # ~0.11 m
        "lon": round(v.lon, 6),
        "speed_kph": round(v.speed_kph, 1),
        "heading": heading,
    }


def encode_batch(pings: list[dict]) -> bytes:
    """The request body. allow_nan=False: NaN isn't valid JSON, so a bug fails here, loudly."""
    return json.dumps(pings, allow_nan=False, separators=(",", ":")).encode()


def now_utc() -> datetime:
    # Not datetime.utcnow(): that returns a naive datetime with no offset, which Go rejects.
    return datetime.now(UTC)
