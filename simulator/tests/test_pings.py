import json
import math
import unittest
import uuid
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

from fleet_sim.pings import build_ping, encode_batch
from fleet_sim.vehicle import Vehicle

# The cross-language contract: Go's TestGoldenV1 decodes the same file.
GOLDEN = Path(__file__).resolve().parents[2] / "internal" / "ping" / "testdata" / "ping_v1.json"


def golden() -> dict:
    return json.loads(GOLDEN.read_text(encoding="utf-8"))


def parse_time(s: str) -> datetime:
    return datetime.fromisoformat(s)  # accepts both "Z" and "+00:00"


class GoldenContractTest(unittest.TestCase):
    def build_from_golden(self) -> dict:
        g = golden()
        v = Vehicle(g["vehicle_id"], g["lat"], g["lon"], g["speed_kph"], g["heading"], 0, 0, 0)
        p = build_ping(v, parse_time(g["recorded_at"]))
        p["event_id"] = g["event_id"]  # the only field that is random by design
        return p

    def test_values_match_golden(self):
        g, p = golden(), self.build_from_golden()
        # Compare parsed values, not strings: Python writes +00:00 where the file has Z.
        self.assertEqual(parse_time(p["recorded_at"]), parse_time(g["recorded_at"]))
        for k in ("v", "event_id", "vehicle_id", "lat", "lon", "speed_kph", "heading"):
            self.assertEqual(p[k], g[k], k)

    def test_same_keys_as_golden(self):
        self.assertEqual(set(self.build_from_golden()), set(golden()))

    def test_event_id_is_a_uuid7(self):
        p = build_ping(Vehicle.new("veh-0001", __import__("random").Random(1)), datetime.now(UTC))
        u = uuid.UUID(p["event_id"])
        self.assertEqual(u.version, 7)
        self.assertEqual(len(p["event_id"]), 36)

    def test_recorded_at_has_offset_and_is_utc(self):
        local = datetime(2026, 11, 28, 12, 15, 30, 123456, tzinfo=timezone(timedelta(hours=3)))
        v = Vehicle("veh-0001", -1.28, 36.82, 10, 90, 0, 0, 0)
        s = build_ping(v, local)["recorded_at"]
        self.assertEqual(s, "2026-11-28T09:15:30.123456+00:00")

    def test_naive_datetime_is_refused(self):
        v = Vehicle("veh-0001", -1.28, 36.82, 10, 90, 0, 0, 0)
        with self.assertRaises(ValueError):
            build_ping(v, datetime(2026, 11, 28, 9, 0, 0))

    def test_heading_never_rounds_to_360(self):
        v = Vehicle("veh-0001", -1.28, 36.82, 10, 359.97, 0, 0, 0)
        self.assertEqual(build_ping(v, datetime.now(UTC))["heading"], 0.0)

    def test_nan_fails_loudly(self):
        with self.assertRaises(ValueError):
            encode_batch([{"lat": math.nan}])


if __name__ == "__main__":
    unittest.main()
