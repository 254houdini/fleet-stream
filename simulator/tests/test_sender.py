import io
import json
import random
import unittest
from datetime import UTC, datetime

from fleet_sim.pings import build_ping, encode_batch
from fleet_sim.runner import Config, Runner
from fleet_sim.sender import Response, Sender
from fleet_sim.vehicle import Vehicle


class FakeTransport:
    """Returns the scripted responses in order; an Exception entry is raised instead."""

    def __init__(self, *script):
        self.script = list(script)
        self.bodies: list[bytes] = []

    def post(self, body: bytes) -> Response:
        self.bodies.append(body)
        r = self.script.pop(0)
        if isinstance(r, Exception):
            raise r
        return r


def batch_body(n=3) -> tuple[bytes, list[str]]:
    rng = random.Random(1)
    pings = [build_ping(Vehicle.new(f"veh-{i:04d}", rng), datetime.now(UTC)) for i in range(n)]
    return encode_batch(pings), [p["event_id"] for p in pings]


def sender(t: FakeTransport, **kw) -> tuple[Sender, list[float]]:
    sleeps: list[float] = []
    return Sender(t, sleep=sleeps.append, rng=random.Random(0), **kw), sleeps


class SenderTest(unittest.TestCase):
    def test_retry_sends_identical_bytes_with_the_same_ids(self):
        t = FakeTransport(ConnectionResetError("reset"), Response(503, b"", retry_after=1), Response(200, b'{"accepted":3}'))
        s, sleeps = sender(t)
        body, ids = batch_body()

        out = s.send(body)
        self.assertEqual((out.result, out.attempts), ("accepted", 3))
        self.assertEqual(len(t.bodies), 3)
        self.assertTrue(all(b == t.bodies[0] for b in t.bodies), "a retry changed the body")
        sent_ids = [[p["event_id"] for p in json.loads(b)] for b in t.bodies]
        self.assertTrue(all(x == ids for x in sent_ids), "a retry changed the event_ids")
        self.assertGreaterEqual(sleeps[1], 1.0, "Retry-After must be honoured")

    def test_400_is_not_retried(self):
        t = FakeTransport(Response(400, b'{"error":"1 of 3 pings are invalid"}'))
        s, sleeps = sender(t)
        out = s.send(batch_body()[0])
        self.assertEqual((out.result, out.attempts, out.status), ("rejected", 1, 400))
        self.assertIn("invalid", out.detail)
        self.assertEqual(sleeps, [])

    def test_413_and_415_are_not_retried(self):
        for code in (413, 415):
            out = sender(FakeTransport(Response(code, b"")))[0].send(b"[]")
            self.assertEqual((out.result, out.attempts), ("rejected", 1))

    def test_gives_up_after_max_attempts(self):
        t = FakeTransport(*[Response(503, b"")] * 4)
        s, sleeps = sender(t, max_attempts=4)
        out = s.send(b"[]")
        self.assertEqual((out.result, out.attempts), ("failed", 4))
        self.assertEqual(len(sleeps), 3)

    def test_backoff_grows_with_jitter_and_a_cap(self):
        s, _ = sender(FakeTransport(), base_delay_s=0.1, max_delay_s=5.0)
        for attempt, base in [(1, 0.1), (2, 0.2), (3, 0.4), (10, 5.0)]:
            d = s.backoff(attempt, None)
            self.assertTrue(base <= d <= 2 * base, (attempt, d))


class DryRunTest(unittest.TestCase):
    def test_dry_run_prints_valid_pings(self):
        out, log = io.StringIO(), io.StringIO()
        cfg = Config(vehicles=3, rate=50, count=10, dry_run=True, seed=1)
        stats = Runner(cfg, out=out, log=log).run()
        lines = out.getvalue().splitlines()
        self.assertEqual(len(lines), 10)
        self.assertEqual(stats.generated, 10)
        pings = [json.loads(line) for line in lines]
        self.assertEqual({p["vehicle_id"] for p in pings}, {"veh-0001", "veh-0002", "veh-0003"})
        self.assertEqual(len({p["event_id"] for p in pings}), 10)

    def test_ack_log_has_only_accepted_ids(self):
        import os
        import tempfile

        path = os.path.join(tempfile.mkdtemp(), "acks.txt")
        responses = iter([Response(200, b""), Response(400, b"bad")] * 50)

        class T:
            def post(self, body):
                return next(responses)

        cfg = Config(vehicles=4, rate=100, count=8, batch_size=2, workers=1, ack_log=path, seed=2)
        runner = Runner(cfg, out=io.StringIO(), log=io.StringIO(),
                        sender_factory=lambda: Sender(T(), sleep=lambda s: None))
        stats = runner.run()
        with open(path, encoding="utf-8") as f:
            acked = f.read().split()
        self.assertEqual(len(acked), stats.accepted)
        self.assertEqual(stats.accepted + stats.rejected, 8)
        self.assertGreater(stats.rejected, 0)


if __name__ == "__main__":
    unittest.main()
