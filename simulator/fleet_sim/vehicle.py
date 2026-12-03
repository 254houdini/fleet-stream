"""Vehicle movement: drive towards random waypoints inside Nairobi, sometimes stopping."""

import math
import random
from dataclasses import dataclass

# Approximate bounding box of Nairobi.
LAT_MIN, LAT_MAX = -1.45, -1.16
LON_MIN, LON_MAX = 36.65, 37.10

M_PER_DEG_LAT = 111_320.0


def m_per_deg_lon(lat: float) -> float:
    return M_PER_DEG_LAT * math.cos(math.radians(lat))


def random_point(rng: random.Random) -> tuple[float, float]:
    return rng.uniform(LAT_MIN, LAT_MAX), rng.uniform(LON_MIN, LON_MAX)


def heading_deg(d_north_m: float, d_east_m: float) -> float:
    """Degrees clockwise from north, in [0, 360). atan2(east, north) puts 0 at north, 90 at east."""
    h = math.degrees(math.atan2(d_east_m, d_north_m)) % 360.0
    return 0.0 if h >= 360.0 else h


@dataclass
class Vehicle:
    vehicle_id: str
    lat: float
    lon: float
    speed_kph: float
    heading: float
    target_lat: float
    target_lon: float
    leg_speed_kph: float
    stopped_for_s: float = 0.0  # > 0 while stopped

    # Movement rules: 20-80 km/h legs; on arrival, sometimes stop for 1-5 minutes.
    STOP_PROBABILITY = 0.35
    STOP_MIN_S, STOP_MAX_S = 60.0, 300.0

    @classmethod
    def new(cls, vehicle_id: str, rng: random.Random) -> "Vehicle":
        lat, lon = random_point(rng)
        tlat, tlon = random_point(rng)
        v = cls(vehicle_id, lat, lon, 0.0, 0.0, tlat, tlon, rng.uniform(20, 80))
        v.heading = v._heading_to_target()
        return v

    def _heading_to_target(self) -> float:
        d_north = (self.target_lat - self.lat) * M_PER_DEG_LAT
        d_east = (self.target_lon - self.lon) * m_per_deg_lon(self.lat)
        return heading_deg(d_north, d_east)

    def step(self, dt_s: float, rng: random.Random) -> None:
        """Advance the vehicle by dt_s seconds."""
        if self.stopped_for_s > 0:
            self.stopped_for_s -= dt_s
            self.speed_kph = 0.0
            if self.stopped_for_s <= 0:
                self.stopped_for_s = 0.0
                self._next_leg(rng)
            return

        d_north = (self.target_lat - self.lat) * M_PER_DEG_LAT
        d_east = (self.target_lon - self.lon) * m_per_deg_lon(self.lat)
        remaining = math.hypot(d_north, d_east)
        self.speed_kph = max(0.0, self.leg_speed_kph + rng.uniform(-3, 3))  # a little traffic noise
        travel = self.speed_kph / 3.6 * dt_s

        if travel >= remaining:  # arrive
            self.lat, self.lon = self.target_lat, self.target_lon
            if rng.random() < self.STOP_PROBABILITY:
                self.stopped_for_s = rng.uniform(self.STOP_MIN_S, self.STOP_MAX_S)
                self.speed_kph = 0.0
            else:
                self._next_leg(rng)
            return

        self.heading = heading_deg(d_north, d_east)
        frac = travel / remaining
        self.lat += d_north * frac / M_PER_DEG_LAT
        self.lon += d_east * frac / m_per_deg_lon(self.lat)

    def _next_leg(self, rng: random.Random) -> None:
        self.target_lat, self.target_lon = random_point(rng)
        self.leg_speed_kph = rng.uniform(20, 80)
        self.heading = self._heading_to_target()
