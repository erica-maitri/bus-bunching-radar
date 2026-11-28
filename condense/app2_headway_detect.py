"""Condense App 2 — Stateful Headway & Predictive Bunching Detection (Vapr Python Transform).

Input topic:
  - zuban-kesari_positions_clean

Output topic:
  - zuban-kesari_headway

Stateful logic:
  1. Stop-level headway: maintains per-(route_id, stop_id) last arrival {bus_id, ts_epoch}
     and computes actual_hw_sec, hw_ratio = actual_hw_sec / 300, and gap_ahead_sec.
  2. Predictive catch-up horizon (time_to_bunch_sec): tracks latest (route_pos_pct, speed_kmh)
     per bus on each route, computes closing velocity (v_trail - v_lead) against the bus
     ahead, and estimates seconds until headway compresses below 40% (800m).
"""

from datetime import datetime, timezone
from typing import Any

SCHEDULED_HW_SEC = 300
LOOP_DISTANCE_M = 8000.0
NORMAL_SPEED_MPS = 24.0 * 1000.0 / 3600.0
BUNCHING_RATIO_THRESHOLD = 0.40
BUNCHING_DIST_M = LOOP_DISTANCE_M * (BUNCHING_RATIO_THRESHOLD / 4.0)  # 800m for 4 buses
EARLY_WARN_HORIZON_SEC = 120

_last_stop_arrival: dict[tuple[str, str], dict[str, Any]] = {}
_last_bus_stop: dict[tuple[str, str], str] = {}
_route_latest_hw: dict[str, dict[str, float]] = {}
_route_bus_kinematics: dict[str, dict[str, dict[str, float]]] = {}


def _parse_ts(ts_str: str) -> float:
    return datetime.fromisoformat(ts_str.replace("Z", "+00:00")).timestamp()


def _utc_iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _predict_catchup(route_id: str, bus_id: str) -> tuple[str | None, float, int | None]:
    """Find nearest bus ahead on the loop and compute (lead_id, closing_mps, time_to_bunch_sec)."""
    buses = _route_bus_kinematics.get(route_id, {})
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


def process_position(record: dict[str, Any]) -> list[dict[str, Any]]:
    """Process one cleaned position event; returns headway & early-warning records."""
    route_id = record.get("route_id")
    bus_id = record.get("bus_id")
    stop_id = record.get("current_stop_id")
    at_stop = bool(record.get("at_stop", False))
    ts_str = record.get("ts")

    if not (route_id and bus_id and stop_id and ts_str):
        return []

    dist_m = (float(record.get("route_pos_pct", 0.0)) / 100.0) * LOOP_DISTANCE_M
    speed_mps = float(record.get("speed_kmh", 24.0)) * 1000.0 / 3600.0
    _route_bus_kinematics.setdefault(route_id, {})[bus_id] = {
        "dist_m": dist_m,
        "speed_mps": speed_mps,
    }

    lead_kin, closing_mps, ttc_sec = _predict_catchup(route_id, bus_id)

    if not at_stop:
        # Emit predictive early-warning headway record only if catch-up is imminent
        if ttc_sec is not None and ttc_sec <= EARLY_WARN_HORIZON_SEC and lead_kin:
            est_hw_sec = max(1, int(round((( _route_bus_kinematics[route_id][lead_kin]["dist_m"] - dist_m) % LOOP_DISTANCE_M) / NORMAL_SPEED_MPS)))
            return [
                {
                    "topic": "zuban-kesari_headway",
                    "key": route_id,
                    "value": {
                        "route_id": route_id,
                        "stop_id": record.get("next_stop_id") or stop_id,
                        "bus_id": bus_id,
                        "lead_bus_id": lead_kin,
                        "ts": ts_str,
                        "scheduled_hw_sec": SCHEDULED_HW_SEC,
                        "actual_hw_sec": est_hw_sec,
                        "hw_ratio": round(est_hw_sec / SCHEDULED_HW_SEC, 2),
                        "gap_ahead_sec": SCHEDULED_HW_SEC,
                        "closing_mps": closing_mps,
                        "time_to_bunch_sec": ttc_sec,
                        "bunched": False,
                        "early_warning": True,
                        "large_gap_ahead": False,
                    },
                }
            ]
        return []

    bus_key = (route_id, bus_id)
    if _last_bus_stop.get(bus_key) == stop_id:
        return []
    _last_bus_stop[bus_key] = stop_id

    ts_epoch = _parse_ts(ts_str)
    stop_key = (route_id, stop_id)
    prev = _last_stop_arrival.get(stop_key)
    _last_stop_arrival[stop_key] = {"bus_id": bus_id, "ts_epoch": ts_epoch}

    if prev is None or prev["bus_id"] == bus_id:
        return []

    actual_hw_sec = max(1, int(round(ts_epoch - prev["ts_epoch"])))
    hw_ratio = round(actual_hw_sec / SCHEDULED_HW_SEC, 2)

    route_hws = _route_latest_hw.setdefault(route_id, {})
    route_hws[bus_id] = actual_hw_sec
    gap_ahead_sec = int(round(route_hws.get(prev["bus_id"], SCHEDULED_HW_SEC)))

    bunched = hw_ratio < BUNCHING_RATIO_THRESHOLD
    large_gap_ahead = gap_ahead_sec > int(SCHEDULED_HW_SEC * 1.60)
    early_warning = (not bunched) and (ttc_sec is not None and ttc_sec <= EARLY_WARN_HORIZON_SEC)

    return [
        {
            "topic": "zuban-kesari_headway",
            "key": route_id,
            "value": {
                "route_id": route_id,
                "stop_id": stop_id,
                "bus_id": bus_id,
                "lead_bus_id": prev["bus_id"],
                "ts": _utc_iso(ts_epoch),
                "scheduled_hw_sec": SCHEDULED_HW_SEC,
                "actual_hw_sec": actual_hw_sec,
                "hw_ratio": hw_ratio,
                "gap_ahead_sec": gap_ahead_sec,
                "closing_mps": closing_mps,
                "time_to_bunch_sec": ttc_sec,
                "bunched": bunched,
                "early_warning": early_warning,
                "large_gap_ahead": large_gap_ahead,
            },
        }
    ]
