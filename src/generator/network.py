"""Synthetic 2-route, 8-stop-per-route bus network definition and geometry helpers."""

import math
import random
import time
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
    """Create 8 evenly spaced buses (4 on R1, 4 on R2) with monotonic seq start."""
    base_seq = int(time.time())
    return [
        # R1: B13 starts just before R1-S3 (2000 m), B14 starts 2000 m behind at 7800 m
        BusState("B11", "R1", 5800.0, NORMAL_SPEED_KMH, 24, seq=base_seq),
        BusState("B12", "R1", 3800.0, NORMAL_SPEED_KMH, 28, seq=base_seq),
        BusState("B13", "R1", 1800.0, NORMAL_SPEED_KMH, 30, seq=base_seq),
        BusState("B14", "R1", 7800.0, NORMAL_SPEED_KMH, 22, seq=base_seq),
        # R2: evenly spaced
        BusState("B21", "R2", 0.0, NORMAL_SPEED_KMH, 25, seq=base_seq),
        BusState("B22", "R2", 2000.0, NORMAL_SPEED_KMH, 27, seq=base_seq),
        BusState("B23", "R2", 4000.0, NORMAL_SPEED_KMH, 21, seq=base_seq),
        BusState("B24", "R2", 6000.0, NORMAL_SPEED_KMH, 26, seq=base_seq),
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


def project_onto_route(route_id: str, lat: float, lon: float) -> dict:
    """Continuously project (lat, lon) onto the closed route polyline (meter-level precision)."""
    stops = ROUTES[route_id]["stops"]
    n = len(stops)
    seg_len = LOOP_DISTANCE_M / n
    cos_lat = math.cos(math.radians(lat))

    best_dist_sq = float("inf")
    best_loop_m = 0.0
    best_seg_idx = 0

    for i in range(n):
        s0 = stops[i]
        s1 = stops[(i + 1) % n]
        # Local equirectangular projection in meters
        ax, ay = 0.0, 0.0
        bx = (s1["lon"] - s0["lon"]) * 111320.0 * cos_lat
        by = (s1["lat"] - s0["lat"]) * 110540.0
        px = (lon - s0["lon"]) * 111320.0 * cos_lat
        py = (lat - s0["lat"]) * 110540.0

        ab_sq = bx * bx + by * by
        t = max(0.0, min(1.0, (px * bx + py * by) / ab_sq)) if ab_sq > 0.0 else 0.0
        cx, cy = t * bx, t * by
        d_sq = (px - cx) ** 2 + (py - cy) ** 2
        if d_sq < best_dist_sq:
            best_dist_sq = d_sq
            best_seg_idx = i
            best_loop_m = (i + t) * seg_len

    nearest_idx = min(
        range(n),
        key=lambda k: ((lat - stops[k]["lat"]) * 110540.0) ** 2
        + (((lon - stops[k]["lon"]) * 111320.0 * cos_lat) ** 2),
    )
    nearest_stop = stops[nearest_idx]
    nearest_err_m = math.sqrt(
        ((lat - nearest_stop["lat"]) * 110540.0) ** 2
        + (((lon - nearest_stop["lon"]) * 111320.0 * cos_lat) ** 2)
    )
    next_stop = stops[(best_seg_idx + 1) % n]
    dist_to_next_m = max(0.0, ((best_seg_idx + 1) * seg_len) - best_loop_m)

    return {
        "dist_m": round(best_loop_m % LOOP_DISTANCE_M, 2),
        "route_pos_pct": round(((best_loop_m % LOOP_DISTANCE_M) / LOOP_DISTANCE_M) * 100.0, 2),
        "current_stop_id": nearest_stop["stop_id"],
        "next_stop_id": next_stop["stop_id"],
        "at_stop": nearest_err_m <= 120.0,
        "dist_to_next_m": round(dist_to_next_m, 1),
        "cross_track_err_m": round(math.sqrt(best_dist_sq), 2),
    }


def step_bus(bus: BusState, dt_sec: float, jam_active: bool) -> None:
    """Advance one bus along its loop, applying jam slowdown around R1-S3 when active."""
    if jam_active and bus.route_id == "R1":
        in_jam_zone = 1900.0 <= bus.dist_m <= 2700.0
        if bus.bus_id == "B13" and in_jam_zone:
            bus.speed_kmh = round(random.uniform(1.5, 3.0), 1)
            bus.passengers = min(bus.capacity, bus.passengers + random.choice([0, 1, 2]))
        elif bus.bus_id == "B14":
            bus.speed_kmh = round(random.uniform(44.0, 48.0), 1)
            bus.passengers = max(12, min(bus.capacity, bus.passengers + random.choice([-1, 0, 0])))
        else:
            bus.speed_kmh = round(NORMAL_SPEED_KMH + random.uniform(-1.5, 1.5), 1)
    else:
        bus.speed_kmh = round(NORMAL_SPEED_KMH + random.uniform(-1.5, 1.5), 1)
        delta_p = random.choice([-1, 0, 0, 1])
        bus.passengers = max(8, min(bus.capacity - 5, bus.passengers + delta_p))

    meters = (bus.speed_kmh * 1000.0 / 3600.0) * dt_sec
    bus.dist_m = (bus.dist_m + meters) % LOOP_DISTANCE_M
    bus.seq += 1
