"""Synthetic 2-route, 8-stop-per-route bus network definition and geometry helpers."""

from dataclasses import dataclass

LOOP_DISTANCE_M = 8000.0
SCHEDULED_HEADWAY_SEC = 300  # 5 min
NORMAL_SPEED_KMH = 24.0      # 2000 m spacing / 6.667 m/s = 300 s headway

ROUTES = {
    "R1": {
        "name": "Central Corridor",
        "scheduled_hw_sec": SCHEDULED_HEADWAY_SEC,
        "stops": [
            {"stop_id": "R1-S1", "name": "Central Station", "seq": 1, "dist_m": 0.0, "lat": 12.9716, "lon": 77.5946},
            {"stop_id": "R1-S2", "name": "Market Square", "seq": 2, "dist_m": 1000.0, "lat": 12.9762, "lon": 77.5985},
            {"stop_id": "R1-S3", "name": "City Hall", "seq": 3, "dist_m": 2000.0, "lat": 12.9808, "lon": 77.6024},
            {"stop_id": "R1-S4", "name": "Tech Park", "seq": 4, "dist_m": 3000.0, "lat": 12.9845, "lon": 77.6085},
            {"stop_id": "R1-S5", "name": "General Hospital", "seq": 5, "dist_m": 4000.0, "lat": 12.9810, "lon": 77.6140},
            {"stop_id": "R1-S6", "name": "University Gate", "seq": 6, "dist_m": 5000.0, "lat": 12.9745, "lon": 77.6120},
            {"stop_id": "R1-S7", "name": "City Stadium", "seq": 7, "dist_m": 6000.0, "lat": 12.9695, "lon": 77.6060},
            {"stop_id": "R1-S8", "name": "North Depot", "seq": 8, "dist_m": 7000.0, "lat": 12.9685, "lon": 77.5990},
        ],
    },
    "R2": {
        "name": "Crosstown Express",
        "scheduled_hw_sec": SCHEDULED_HEADWAY_SEC,
        "stops": [
            {"stop_id": "R2-S1", "name": "West Gate", "seq": 1, "dist_m": 0.0, "lat": 12.9660, "lon": 77.5810},
            {"stop_id": "R2-S2", "name": "Arts District", "seq": 2, "dist_m": 1000.0, "lat": 12.9690, "lon": 77.5878},
            {"stop_id": "R2-S3", "name": "Central Station", "seq": 3, "dist_m": 2000.0, "lat": 12.9716, "lon": 77.5946},
            {"stop_id": "R2-S4", "name": "Riverfront", "seq": 4, "dist_m": 3000.0, "lat": 12.9742, "lon": 77.6015},
            {"stop_id": "R2-S5", "name": "Metro Mall", "seq": 5, "dist_m": 4000.0, "lat": 12.9768, "lon": 77.6088},
            {"stop_id": "R2-S6", "name": "Midtown", "seq": 6, "dist_m": 5000.0, "lat": 12.9735, "lon": 77.6160},
            {"stop_id": "R2-S7", "name": "Airport Road", "seq": 7, "dist_m": 6000.0, "lat": 12.9675, "lon": 77.6145},
            {"stop_id": "R2-S8", "name": "East Terminal", "seq": 8, "dist_m": 7000.0, "lat": 12.9635, "lon": 77.6010},
        ],
    },
}


@dataclass
class BusState:
    bus_id: str
    route_id: str
    dist_m: float
    speed_kmh: float
    passengers: int
    capacity: int = 60
    seq: int = 0


def initial_buses() -> list[BusState]:
    """Create 8 evenly spaced buses (4 on R1, 4 on R2)."""
    return [
        # R1: B13 starts just before R1-S3 (2000 m), B14 starts 2000 m behind at 7800 m
        BusState("B11", "R1", 5800.0, NORMAL_SPEED_KMH, 24),
        BusState("B12", "R1", 3800.0, NORMAL_SPEED_KMH, 28),
        BusState("B13", "R1", 1800.0, NORMAL_SPEED_KMH, 30),
        BusState("B14", "R1", 7800.0, NORMAL_SPEED_KMH, 22),
        # R2: evenly spaced
        BusState("B21", "R2", 0.0, NORMAL_SPEED_KMH, 25),
        BusState("B22", "R2", 2000.0, NORMAL_SPEED_KMH, 27),
        BusState("B23", "R2", 4000.0, NORMAL_SPEED_KMH, 21),
        BusState("B24", "R2", 6000.0, NORMAL_SPEED_KMH, 26),
    ]


def interpolate_lat_lon(route_id: str, dist_m: float) -> tuple[float, float]:
    """Linearly interpolate (lat, lon) along the circular 8-stop route."""
    stops = ROUTES[route_id]["stops"]
    d = dist_m % LOOP_DISTANCE_M
    seg_len = LOOP_DISTANCE_M / len(stops)
    idx = int(d // seg_len) % len(stops)
    nxt = (idx + 1) % len(stops)
    frac = (d - idx * seg_len) / seg_len
    s0, s1 = stops[idx], stops[nxt]
    lat = s0["lat"] + (s1["lat"] - s0["lat"]) * frac
    lon = s0["lon"] + (s1["lon"] - s0["lon"]) * frac
    return round(lat, 6), round(lon, 6)
