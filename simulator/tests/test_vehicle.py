import math
import random
import unittest

from fleet_sim.vehicle import (LAT_MAX, LAT_MIN, LON_MAX, LON_MIN, M_PER_DEG_LAT, Vehicle, heading_deg,
                               m_per_deg_lon)


def distance_m(lat1, lon1, lat2, lon2) -> float:
    return math.hypot((lat2 - lat1) * M_PER_DEG_LAT, (lon2 - lon1) * m_per_deg_lon(lat1))


class VehicleTest(unittest.TestCase):
    def test_stays_inside_the_bounding_box(self):
        rng = random.Random(42)
        vehicles = [Vehicle.new(f"veh-{i:04d}", rng) for i in range(50)]
        for _ in range(2000):
            for v in vehicles:
                v.step(1.0, rng)
                self.assertTrue(LAT_MIN <= v.lat <= LAT_MAX and LON_MIN <= v.lon <= LON_MAX, (v.lat, v.lon))

    def test_moves_the_distance_its_speed_implies(self):
        rng = random.Random(7)
        v = Vehicle.new("veh-0001", rng)
        v.target_lat, v.target_lon = LAT_MAX, LON_MAX  # far away: no arrival during the test
        v.lat, v.lon = LAT_MIN, LON_MIN
        for _ in range(60):
            lat, lon = v.lat, v.lon
            v.step(1.0, rng)
            moved = distance_m(lat, lon, v.lat, v.lon)
            self.assertAlmostEqual(moved, v.speed_kph / 3.6, delta=0.05 + 0.001 * moved)
            self.assertTrue(17 <= v.speed_kph <= 83, v.speed_kph)

    def test_stops_happen_and_last_one_to_five_minutes(self):
        rng = random.Random(3)
        v = Vehicle.new("veh-0001", rng)
        stops, stopped_s, longest = 0, 0.0, 0.0
        for _ in range(200_000):
            was_stopped = v.stopped_for_s > 0
            v.step(1.0, rng)
            if v.stopped_for_s > 0:
                if not was_stopped:
                    stops += 1
                    stopped_s = 0.0
                stopped_s += 1
                longest = max(longest, stopped_s)
                self.assertEqual(v.speed_kph, 0.0)
        self.assertGreater(stops, 3)
        self.assertLessEqual(longest, 301)

    def test_heading(self):
        self.assertAlmostEqual(heading_deg(1, 0), 0)    # north
        self.assertAlmostEqual(heading_deg(0, 1), 90)   # east
        self.assertAlmostEqual(heading_deg(-1, 0), 180)  # south
        self.assertAlmostEqual(heading_deg(0, -1), 270)  # west
        for n, e in [(1, -1e-12), (0.3, -0.7), (-2, -2)]:
            h = heading_deg(n, e)
            self.assertTrue(0 <= h < 360, h)

    def test_seed_repeats_a_run(self):
        def run(seed):
            rng = random.Random(seed)
            v = Vehicle.new("veh-0001", rng)
            for _ in range(100):
                v.step(1.0, rng)
            return v.lat, v.lon

        self.assertEqual(run(5), run(5))
        self.assertNotEqual(run(5), run(6))


if __name__ == "__main__":
    unittest.main()
