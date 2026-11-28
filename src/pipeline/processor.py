"""Reference 3-stage stream processor matching Condense Apps 1-3.

Implements:
  - Stage 1: GPS cleaning, deduplication, and route/stop snapping
  - Stage 2: Stateful stop-level headway + predictive time-to-bunching (tau_bunch)
  - Stage 3: Closed-form optimal hold control h* minimizing downstream wait + onboard delay
"""

import math
from datetime import datetime
from typing import Any

from src.generator.network import (
    LOOP_DISTANCE_M,
    NORMAL_SPEED_KMH,
    ROUTES,
    SCHEDULED_HEADWAY_SEC,
    project_onto_route,
)

BUNCHING_RATIO_THRESHOLD = 0.40
BUNCHING_DIST_M = LOOP_DISTANCE_M * (BUNCHING_RATIO_THRESHOLD / 4.0)
AT_STOP_RADIUS_M = 120.0
EARLY_WARN_HORIZON_SEC = 120

PAX_ARRIVAL_RATE_PER_SEC = 0.035
DOWNSTREAM_STOPS = 4
IN_VEHICLE_WAIT_WEIGHT = 0.50


def _haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def _parse_ts(ts_str: str) -> float:
    return datetime.fromisoformat(ts_str.replace("Z", "+00:00")).timestamp()


def expected_wait_sec(hws: list[float]) -> int:
    """Osuna-Newell headway variance expected wait time: E[W] = (mean(H)/2)*(1 + CV^2)."""
    if not hws:
        return int(SCHEDULED_HEADWAY_SEC / 2)
    avg = sum(hws) / len(hws)
    var = sum((x - avg) ** 2 for x in hws) / len(hws)
    cv = math.sqrt(var) / max(1.0, avg)
    return int(round((avg / 2.0) * (1.0 + cv * cv)))


def solve_optimal_hold(actual_hw_sec: int, behind_hw_sec: int, onboard_pax: int) -> dict[str, Any]:
    """Closed-form optimal hold h* minimizing downstream wait + weighted onboard delay."""
    raw_h = ((behind_hw_sec - actual_hw_sec) / 2.0) - (
        (IN_VEHICLE_WAIT_WEIGHT * onboard_pax) / (2.0 * PAX_ARRIVAL_RATE_PER_SEC * DOWNSTREAM_STOPS)
    )
    h_opt = max(0, min(240, int(round(raw_h / 15.0) * 15)))

    cost_rate = PAX_ARRIVAL_RATE_PER_SEC * DOWNSTREAM_STOPS
    j0 = 0.5 * cost_rate * (actual_hw_sec ** 2 + behind_hw_sec ** 2)
    jh = 0.5 * cost_rate * ((actual_hw_sec + h_opt) ** 2 + max(30, behind_hw_sec - h_opt) ** 2) + (
        IN_VEHICLE_WAIT_WEIGHT * onboard_pax * h_opt
    )
    net_pax_min_saved = round(max(0.0, (j0 - jh) / 60.0), 1)

    wait_before = expected_wait_sec([float(actual_hw_sec), float(behind_hw_sec)])
    wait_after = expected_wait_sec([float(actual_hw_sec + h_opt), float(max(30, behind_hw_sec - h_opt))])
    reduction_pct = max(0, int(round(((wait_before - wait_after) / max(1, wait_before)) * 100)))

    return {
        "hold_sec": h_opt,
        "wait_before_sec": wait_before,
        "wait_after_sec": wait_after,
        "est_wait_reduction_pct": reduction_pct,
        "net_pax_min_saved": net_pax_min_saved,
    }


def simulate_counterfactual(
    actual_hw_sec: int,
    behind_hw_sec: int,
    hold_sec: int,
    lead_speed_kmh: float = 12.0,
    trail_speed_kmh: float = 34.0,
    horizon_sec: int = 600,
) -> dict[str, Any]:
    """Deterministic 10-min Digital-Twin rollout: Branch A (No Hold) vs Branch B (Optimal Hold h*).

    Models positive bunching feedback (Daganzo instability): a bus with a larger gap
    picks up more riders and slows down slightly, while a trailing bus speeds up.
    """
    normal_mps = NORMAL_SPEED_KMH * 1000.0 / 3600.0
    dt = 30
    steps = horizon_sec // dt

    # Branch A: No intervention (bunching worsens as lead slows & trailer catches up)
    hw_a = float(actual_hw_sec)
    beh_a = float(behind_hw_sec)
    # Branch B: Apply hold_sec at t=30s (next stop), then both cruise toward normal speed
    hw_b = float(actual_hw_sec)
    beh_b = float(behind_hw_sec)

    trajectory = []
    recovery_sec = None

    for step in range(steps + 1):
        t = step * dt
        trajectory.append({
            "t_sec": t,
            "hw_no_hold_sec": int(round(hw_a)),
            "hw_with_hold_sec": int(round(hw_b)),
        })
        if recovery_sec is None and hw_b >= SCHEDULED_HEADWAY_SEC * 0.70:
            recovery_sec = t

        # Step Branch A (unstable feedback when bunched)
        rel_a = (trail_speed_kmh - lead_speed_kmh) * (1000.0 / 3600.0) / normal_mps
        if hw_a < SCHEDULED_HEADWAY_SEC * 0.85:
            drift_a = max(2.0, rel_a * 6.0)
            hw_a = max(15.0, hw_a - drift_a)
            beh_a = min(580.0, beh_a + drift_a)

        # Step Branch B (hold applied across first hold_sec)
        if t < hold_sec:
            gain = min(dt, hold_sec - t)
            hw_b = min(SCHEDULED_HEADWAY_SEC * 1.1, hw_b + gain * 0.95)
            beh_b = max(120.0, beh_b - gain * 0.95)
        else:
            # Gentle headway relaxation toward 300s
            hw_b += (SCHEDULED_HEADWAY_SEC - hw_b) * 0.08
            beh_b += (SCHEDULED_HEADWAY_SEC - beh_b) * 0.08

    cv_no_hold = round(abs(beh_a - hw_a) / max(1.0, hw_a + beh_a), 2)
    cv_with_hold = round(abs(beh_b - hw_b) / max(1.0, hw_b + beh_b), 2)

    return {
        "horizon_sec": horizon_sec,
        "cv_no_hold": cv_no_hold,
        "cv_with_hold": cv_with_hold,
        "final_hw_no_hold_sec": int(round(hw_a)),
        "final_hw_with_hold_sec": int(round(hw_b)),
        "recovery_time_sec": recovery_sec if recovery_sec is not None else horizon_sec,
        "cascade_prevented": hw_a <= 35.0 and hw_b >= 180.0,
        "trajectory": trajectory,
    }


class BusBunchingPipeline:
    """Stateful 3-stage processor: Clean/Map -> Headway/Predict -> Optimize/Enrich/Route."""

    def __init__(self) -> None:
        self._last_seq: dict[str, int] = {}
        self._last_stop_arrival: dict[tuple[str, str], dict[str, Any]] = {}
        self._last_bus_stop: dict[tuple[str, str], str] = {}
        self._route_latest_hw: dict[str, dict[str, float]] = {}
        self._latest_load: dict[str, dict[str, Any]] = {}
        self._active_traffic: dict[str, dict[str, Any]] = {}
        self._route_bus_pos: dict[str, dict[str, dict[str, Any]]] = {}
        self._route_bus_kinematics: dict[str, dict[str, dict[str, float]]] = {}
        self._route_bunched_pairs: dict[str, set[tuple[str, str]]] = {}
        self._alert_seq = 100

    # --- Stage 1: Clean & Map ---
    def clean_and_map(self, raw_gps: dict[str, Any]) -> dict[str, Any] | None:
        bus_id = raw_gps.get("bus_id")
        route_id = raw_gps.get("route_id")
        lat = raw_gps.get("lat")
        lon = raw_gps.get("lon")
        speed = raw_gps.get("speed_kmh")
        seq = raw_gps.get("seq")
        ts = raw_gps.get("ts")

        if not (bus_id and route_id in ROUTES and ts is not None and seq is not None):
            return None
        if lat is None or lon is None or not (-90.0 <= float(lat) <= 90.0 and -180.0 <= float(lon) <= 180.0):
            return None
        if speed is None or not (0.0 <= float(speed) <= 120.0):
            return None

        seq_int = int(seq)
        if seq_int <= self._last_seq.get(bus_id, -1):
            return None
        self._last_seq[bus_id] = seq_int

        proj = project_onto_route(route_id, float(lat), float(lon))

        clean = {
            "bus_id": bus_id,
            "route_id": route_id,
            "ts": ts,
            "lat": float(lat),
            "lon": float(lon),
            "speed_kmh": float(speed),
            "route_pos_pct": proj["route_pos_pct"],
            "dist_m": proj["dist_m"],
            "current_stop_id": proj["current_stop_id"],
            "next_stop_id": proj["next_stop_id"],
            "at_stop": proj["at_stop"],
            "cross_track_err_m": proj["cross_track_err_m"],
        }
        self._route_bus_pos.setdefault(route_id, {})[bus_id] = clean
        self._route_bus_kinematics.setdefault(route_id, {})[bus_id] = {
            "dist_m": proj["dist_m"],
            "speed_mps": float(speed) * 1000.0 / 3600.0,
        }
        return clean

    def _predict_catchup(self, route_id: str, bus_id: str) -> tuple[str | None, float, int | None]:
        buses = self._route_bus_kinematics.get(route_id, {})
        me = buses.get(bus_id)
        if not me or len(buses) < 2:
            return None, 0.0, None
        best_lead = None
        best_gap_m = LOOP_DISTANCE_M + 1.0
        for other_id, other in buses.items():
            if other_id == bus_id:
                continue
            gap_m = (other["dist_m"] - me["dist_m"]) % LOOP_DISTANCE_M
            if 0.0 < gap_m < best_gap_m:
                best_gap_m = gap_m
                best_lead = other_id
        if best_lead is None:
            return None, 0.0, None
        closing_mps = round(me["speed_mps"] - buses[best_lead]["speed_mps"], 2)
        if closing_mps > 0.5 and best_gap_m > BUNCHING_DIST_M:
            ttc = int(round((best_gap_m - BUNCHING_DIST_M) / closing_mps))
            return best_lead, closing_mps, ttc
        return best_lead, closing_mps, None

    # --- Stage 2: Stateful Headway & Predictive Bunching Detection ---
    def compute_headway(self, pos: dict[str, Any]) -> dict[str, Any] | None:
        if not pos.get("at_stop"):
            return None

        route_id = pos["route_id"]
        bus_id = pos["bus_id"]
        stop_id = pos["current_stop_id"]

        bus_key = (route_id, bus_id)
        if self._last_bus_stop.get(bus_key) == stop_id:
            return None
        self._last_bus_stop[bus_key] = stop_id

        ts_epoch = _parse_ts(pos["ts"])
        stop_key = (route_id, stop_id)
        prev = self._last_stop_arrival.get(stop_key)
        self._last_stop_arrival[stop_key] = {"bus_id": bus_id, "ts_epoch": ts_epoch}

        if prev is None or prev["bus_id"] == bus_id:
            return None

        actual_hw_sec = max(1, int(round(ts_epoch - prev["ts_epoch"])))
        hw_ratio = round(actual_hw_sec / SCHEDULED_HEADWAY_SEC, 2)

        route_hws = self._route_latest_hw.setdefault(route_id, {})
        route_hws[bus_id] = actual_hw_sec
        gap_ahead_sec = int(round(route_hws.get(prev["bus_id"], SCHEDULED_HEADWAY_SEC)))
        _, closing_mps, ttc_sec = self._predict_catchup(route_id, bus_id)

        bunched = hw_ratio < BUNCHING_RATIO_THRESHOLD
        early_warning = (not bunched) and (ttc_sec is not None and ttc_sec <= EARLY_WARN_HORIZON_SEC)

        return {
            "route_id": route_id,
            "stop_id": stop_id,
            "bus_id": bus_id,
            "lead_bus_id": prev["bus_id"],
            "ts": pos["ts"],
            "scheduled_hw_sec": SCHEDULED_HEADWAY_SEC,
            "actual_hw_sec": actual_hw_sec,
            "hw_ratio": hw_ratio,
            "gap_ahead_sec": gap_ahead_sec,
            "closing_mps": closing_mps,
            "time_to_bunch_sec": ttc_sec,
            "bunched": bunched,
            "early_warning": early_warning,
            "large_gap_ahead": gap_ahead_sec > int(SCHEDULED_HEADWAY_SEC * 1.6),
        }

    # --- Stage 3: Enrich, Optimize & Route ---
    def update_load(self, load_rec: dict[str, Any]) -> None:
        bus_id = load_rec.get("bus_id")
        if bus_id:
            self._latest_load[bus_id] = load_rec

    def update_traffic(self, traffic_rec: dict[str, Any]) -> None:
        route_id = traffic_rec.get("route_id")
        if route_id:
            self._active_traffic[route_id] = traffic_rec

    def _load_info(self, bus_id: str) -> tuple[int, int]:
        rec = self._latest_load.get(bus_id)
        if not rec:
            return 24, 40
        cap = max(1, int(rec.get("capacity", 60)))
        pax = int(rec.get("passengers", 24))
        return pax, min(100, max(0, int(round((pax / cap) * 100))))

    def enrich_and_route(self, hw: dict[str, Any]) -> dict[str, Any]:
        route_id = hw["route_id"]
        bus_id = hw["bus_id"]
        lead_bus_id = hw["lead_bus_id"]
        stop_id = hw["stop_id"]
        actual_hw_sec = int(hw["actual_hw_sec"])
        hw_ratio = float(hw["hw_ratio"])
        early_warn = bool(hw.get("early_warning", False))
        ttc_sec = hw.get("time_to_bunch_sec")

        pairs = self._route_bunched_pairs.setdefault(route_id, set())
        pair_key = (lead_bus_id, bus_id)

        alert = None
        if hw_ratio < BUNCHING_RATIO_THRESHOLD or early_warn:
            if hw_ratio < BUNCHING_RATIO_THRESHOLD:
                pairs.add(pair_key)
            self._alert_seq += 1
            _, lead_load = self._load_info(lead_bus_id)
            trail_pax, trail_load = self._load_info(bus_id)
            ev = self._active_traffic.get(route_id, {})
            traf_delay = int(ev.get("delay_sec", 0)) if ev.get("active") else 0

            hw_pts = max(0.0, min(55.0, (1.0 - hw_ratio) * 65.0))
            load_pts = max(0.0, min(25.0, (lead_load / 100.0) * 25.0))
            traf_pts = max(0.0, min(20.0, (traf_delay / 180.0) * 20.0))
            score = int(round(min(100.0, hw_pts + load_pts + traf_pts)))
            severity = ("CRITICAL" if score >= 75 else ("HIGH" if score >= 50 else "WARN")) if hw_ratio < BUNCHING_RATIO_THRESHOLD else "WARN"

            behind_hw_sec = max(SCHEDULED_HEADWAY_SEC, (2 * SCHEDULED_HEADWAY_SEC) - actual_hw_sec)
            opt = solve_optimal_hold(actual_hw_sec, behind_hw_sec, trail_pax)
            twin = simulate_counterfactual(actual_hw_sec, behind_hw_sec, opt["hold_sec"])

            stops = ROUTES[route_id]["stops"]
            stop_idx = next((i for i, s in enumerate(stops) if s["stop_id"] == stop_id), 0)
            nxt = stops[(stop_idx + 1) % len(stops)]

            if trail_load >= 75 or opt["hold_sec"] < 30:
                action_type = "EXPRESS_SKIP_STOP"
                rec_text = (
                    f"Run {bus_id} express past {nxt['stop_id']} ({nxt['name']}) — "
                    f"onboard load {trail_load}% too high to hold"
                )
            elif early_warn and hw_ratio >= BUNCHING_RATIO_THRESHOLD:
                action_type = "PREEMPTIVE_HOLD"
                hold_min = round(opt["hold_sec"] / 60.0, 1)
                rec_text = (
                    f"Early warning (bunching in ~{ttc_sec}s): Pre-hold {bus_id} for "
                    f"{opt['hold_sec']}s ({hold_min} min) at {nxt['stop_id']} ({nxt['name']})"
                )
            else:
                action_type = "OPTIMAL_HOLD"
                hold_min = round(opt["hold_sec"] / 60.0, 1)
                rec_text = (
                    f"Hold {bus_id} for {opt['hold_sec']}s ({hold_min} min) at "
                    f"{nxt['stop_id']} ({nxt['name']}) · Wait {opt['wait_before_sec']}s→{opt['wait_after_sec']}s"
                )

            alert = {
                "alert_id": f"AL-{self._alert_seq}",
                "route_id": route_id,
                "ts": hw["ts"],
                "action_type": action_type,
                "trailing_bus_id": bus_id,
                "lead_bus_id": lead_bus_id,
                "stop_id": stop_id,
                "actual_hw_sec": actual_hw_sec,
                "scheduled_hw_sec": SCHEDULED_HEADWAY_SEC,
                "hw_ratio": round(hw_ratio, 2),
                "time_to_bunch_sec": ttc_sec,
                "lead_load_pct": lead_load,
                "trailing_load_pct": trail_load,
                "traffic_delay_sec": traf_delay,
                "severity": severity,
                "severity_score": score,
                "recommended_action": rec_text,
                "hold_sec": opt["hold_sec"],
                "wait_before_sec": opt["wait_before_sec"],
                "wait_after_sec": opt["wait_after_sec"],
                "est_wait_reduction_pct": opt["est_wait_reduction_pct"],
                "net_pax_min_saved": opt["net_pax_min_saved"],
                "counterfactual": twin,
            }
        else:
            pairs.discard(pair_key)

        hws = [float(v) for v in self._route_latest_hw.get(route_id, {}).values()]
        avg_hw = sum(hws) / len(hws) if hws else float(SCHEDULED_HEADWAY_SEC)
        var = sum((x - avg_hw) ** 2 for x in hws) / len(hws) if hws else 0.0
        cv = math.sqrt(var) / max(1.0, avg_hw)

        metrics = {
            "route_id": route_id,
            "ts": hw["ts"],
            "active_buses": len(self._route_bus_pos.get(route_id, {})),
            "avg_headway_sec": int(round(avg_hw)),
            "headway_cv": round(cv, 2),
            "bunched_pairs": len(pairs),
            "avg_wait_sec": expected_wait_sec(hws),
        }
        return {"alert": alert, "metrics": metrics}
