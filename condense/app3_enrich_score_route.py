"""Condense App 3 — Optimal Hold Control, Enrichment & Routing (Vapr Python Transform).

Mathematical formulation (Control-Theoretic Headway Holding):
  Minimize total passenger-seconds cost J(h) across downstream stops & onboard riders:
    J(h) = (lambda * N_down / 2) * ((H_trail + h)^2 + (H_behind - h)^2) + alpha * P_on * h
  Closed-form optimal hold:
    h* = (H_behind - H_trail) / 2 - (alpha * P_on) / (2 * lambda * N_down)
  Expected passenger wait time uses the Osuna-Newell headway variance formula:
    E[W] = (mean(H) / 2) * (1 + CV_H^2)
"""

import math
from datetime import datetime, timezone
from typing import Any

SCHEDULED_HW_SEC = 300
LOOP_DISTANCE_M = 8000.0
PAX_ARRIVAL_RATE_PER_SEC = 0.035   # ~2.1 pax/min per downstream stop
DOWNSTREAM_STOPS = 4
IN_VEHICLE_WAIT_WEIGHT = 0.50       # alpha: onboard delay vs. out-of-vehicle wait

STOP_NAMES = {
    "R1-S1": "Central Station", "R1-S2": "Market Square", "R1-S3": "City Hall", "R1-S4": "Tech Park",
    "R1-S5": "General Hospital", "R1-S6": "University Gate", "R1-S7": "City Stadium", "R1-S8": "North Depot",
    "R2-S1": "West Gate", "R2-S2": "Arts District", "R2-S3": "Central Station", "R2-S4": "Riverfront",
    "R2-S5": "Metro Mall", "R2-S6": "Midtown", "R2-S7": "Airport Road", "R2-S8": "East Terminal",
}

NEXT_STOP = {
    "R1-S1": "R1-S2", "R1-S2": "R1-S3", "R1-S3": "R1-S4", "R1-S4": "R1-S5",
    "R1-S5": "R1-S6", "R1-S6": "R1-S7", "R1-S7": "R1-S8", "R1-S8": "R1-S1",
    "R2-S1": "R2-S2", "R2-S2": "R2-S3", "R2-S3": "R2-S4", "R2-S4": "R2-S5",
    "R2-S5": "R2-S6", "R2-S6": "R2-S7", "R2-S7": "R2-S8", "R2-S8": "R2-S1",
}

_latest_load: dict[str, dict[str, Any]] = {}
_active_traffic: dict[str, dict[str, Any]] = {}
_route_bus_pos: dict[str, dict[str, dict[str, Any]]] = {}
_route_bus_hw: dict[str, dict[str, int]] = {}
_route_bunched_pairs: dict[str, set[tuple[str, str]]] = {}
_alert_seq = 100


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _load_info(bus_id: str) -> tuple[int, int]:
    rec = _latest_load.get(bus_id)
    if not rec:
        return 24, 40
    cap = max(1, int(rec.get("capacity", 60)))
    pax = int(rec.get("passengers", 24))
    return pax, min(100, max(0, int(round((pax / cap) * 100))))


def _traffic_delay(route_id: str) -> int:
    ev = _active_traffic.get(route_id)
    if not ev or not ev.get("active", False):
        return 0
    return int(ev.get("delay_sec", 0))


def _expected_wait_sec(hws: list[float]) -> int:
    if not hws:
        return int(SCHEDULED_HW_SEC / 2)
    avg = sum(hws) / len(hws)
    var = sum((x - avg) ** 2 for x in hws) / len(hws)
    cv = math.sqrt(var) / max(1.0, avg)
    return int(round((avg / 2.0) * (1.0 + cv * cv)))


def _optimal_hold(actual_hw_sec: int, behind_hw_sec: int, onboard_pax: int) -> dict[str, Any]:
    """Closed-form hold optimization minimizing downstream wait + weighted onboard delay."""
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

    wait_before = _expected_wait_sec([float(actual_hw_sec), float(behind_hw_sec)])
    wait_after = _expected_wait_sec([float(actual_hw_sec + h_opt), float(max(30, behind_hw_sec - h_opt))])
    reduction_pct = max(0, int(round(((wait_before - wait_after) / max(1, wait_before)) * 100)))

    return {
        "hold_sec": h_opt,
        "wait_before_sec": wait_before,
        "wait_after_sec": wait_after,
        "est_wait_reduction_pct": reduction_pct,
        "net_pax_min_saved": net_pax_min_saved,
    }


def _compute_severity(hw_ratio: float, lead_load_pct: int, traffic_delay_sec: int) -> tuple[int, str]:
    hw_pts = max(0.0, min(55.0, (1.0 - hw_ratio) * 65.0))
    load_pts = max(0.0, min(25.0, (lead_load_pct / 100.0) * 25.0))
    traf_pts = max(0.0, min(20.0, (traffic_delay_sec / 180.0) * 20.0))
    score = int(round(min(100.0, hw_pts + load_pts + traf_pts)))
    level = "CRITICAL" if score >= 75 else ("HIGH" if score >= 50 else "WARN")
    return score, level


def _compute_route_metrics(route_id: str, ts: str) -> dict[str, Any]:
    hws = [float(v) for v in _route_bus_hw.get(route_id, {}).values()]
    active_buses = len(_route_bus_pos.get(route_id, {}))
    avg_hw = (sum(hws) / len(hws)) if hws else float(SCHEDULED_HW_SEC)
    var = (sum((x - avg_hw) ** 2 for x in hws) / len(hws)) if hws else 0.0
    cv = math.sqrt(var) / max(1.0, avg_hw)
    return {
        "topic": "zuban-kesari_metrics",
        "key": route_id,
        "value": {
            "route_id": route_id,
            "ts": ts,
            "active_buses": active_buses,
            "avg_headway_sec": int(round(avg_hw)),
            "headway_cv": round(cv, 2),
            "bunched_pairs": len(_route_bunched_pairs.get(route_id, set())),
            "avg_wait_sec": _expected_wait_sec(hws),
        },
    }


def process_event(topic: str, record: dict[str, Any]) -> list[dict[str, Any]]:
    global _alert_seq
    outputs: list[dict[str, Any]] = []
    ts = record.get("ts") or _utc_now()

    if topic.endswith("load_raw"):
        if record.get("bus_id"):
            _latest_load[record["bus_id"]] = record
        return outputs

    if topic.endswith("traffic_events"):
        if record.get("route_id"):
            _active_traffic[record["route_id"]] = record
        return outputs

    if topic.endswith("positions_clean"):
        route_id = record.get("route_id")
        bus_id = record.get("bus_id")
        next_stop = record.get("next_stop_id")
        if route_id and bus_id:
            _route_bus_pos.setdefault(route_id, {})[bus_id] = record
            if next_stop:
                speed_mps = max(2.0, float(record.get("speed_kmh", 24.0)) * 1000.0 / 3600.0)
                pos_m = (float(record.get("route_pos_pct", 0.0)) / 100.0) * LOOP_DISTANCE_M
                dist_to_next = 1000.0 - (pos_m % 1000.0)
                _, load_pct = _load_info(bus_id)
                bunched_flag = any(bus_id in p for p in _route_bunched_pairs.get(route_id, set()))
                outputs.append(
                    {
                        "topic": "zuban-kesari_eta_display",
                        "key": route_id,
                        "value": {
                            "route_id": route_id,
                            "stop_id": next_stop,
                            "bus_id": bus_id,
                            "ts": ts,
                            "eta_sec": max(10, int(round(dist_to_next / speed_mps))),
                            "load_pct": load_pct,
                            "bunched": bunched_flag,
                        },
                    }
                )
        return outputs

    if topic.endswith("headway"):
        route_id = record.get("route_id")
        bus_id = record.get("bus_id")
        lead_bus_id = record.get("lead_bus_id")
        stop_id = record.get("stop_id")
        actual_hw_sec = int(record.get("actual_hw_sec", SCHEDULED_HW_SEC))
        hw_ratio = float(record.get("hw_ratio", 1.0))
        early_warn = bool(record.get("early_warning", False))
        ttc_sec = record.get("time_to_bunch_sec")

        if not (route_id and bus_id and lead_bus_id and stop_id):
            return outputs

        _route_bus_hw.setdefault(route_id, {})[bus_id] = actual_hw_sec
        pairs = _route_bunched_pairs.setdefault(route_id, set())
        pair_key = (lead_bus_id, bus_id)

        if hw_ratio < 0.40 or early_warn:
            if hw_ratio < 0.40:
                pairs.add(pair_key)
            _alert_seq += 1
            _, lead_load = _load_info(lead_bus_id)
            trail_pax, trail_load = _load_info(bus_id)
            traf_delay = _traffic_delay(route_id)
            score, severity = _compute_severity(hw_ratio, lead_load, traf_delay)

            # Gap behind trailing bus is ~ 2*SCHEDULED_HW - actual_hw when 2 buses pair up
            behind_hw_sec = max(SCHEDULED_HW_SEC, (2 * SCHEDULED_HW_SEC) - actual_hw_sec)
            opt = _optimal_hold(actual_hw_sec, behind_hw_sec, trail_pax)

            next_stop = NEXT_STOP.get(stop_id, stop_id)
            next_stop_name = STOP_NAMES.get(next_stop, next_stop)

            if trail_load >= 75 or opt["hold_sec"] < 30:
                action_type = "EXPRESS_SKIP_STOP"
                rec_text = (
                    f"Run {bus_id} express past {next_stop} ({next_stop_name}) — "
                    f"onboard load {trail_load}% too high to hold"
                )
            elif early_warn and hw_ratio >= 0.40:
                action_type = "PREEMPTIVE_HOLD"
                hold_min = round(opt["hold_sec"] / 60.0, 1)
                rec_text = (
                    f"Early warning (bunching in ~{ttc_sec}s): Pre-hold {bus_id} for "
                    f"{opt['hold_sec']}s ({hold_min} min) at {next_stop} ({next_stop_name})"
                )
            else:
                action_type = "OPTIMAL_HOLD"
                hold_min = round(opt["hold_sec"] / 60.0, 1)
                rec_text = (
                    f"Hold {bus_id} for {opt['hold_sec']}s ({hold_min} min) at "
                    f"{next_stop} ({next_stop_name}) · Wait {opt['wait_before_sec']}s→{opt['wait_after_sec']}s"
                )

            outputs.append(
                {
                    "topic": "zuban-kesari_bunching_alerts",
                    "key": route_id,
                    "value": {
                        "alert_id": f"AL-{_alert_seq}",
                        "route_id": route_id,
                        "ts": ts,
                        "action_type": action_type,
                        "trailing_bus_id": bus_id,
                        "lead_bus_id": lead_bus_id,
                        "stop_id": stop_id,
                        "actual_hw_sec": actual_hw_sec,
                        "scheduled_hw_sec": SCHEDULED_HW_SEC,
                        "hw_ratio": round(hw_ratio, 2),
                        "time_to_bunch_sec": ttc_sec,
                        "lead_load_pct": lead_load,
                        "trailing_load_pct": trail_load,
                        "traffic_delay_sec": traf_delay,
                        "severity": severity if hw_ratio < 0.40 else "WARN",
                        "severity_score": score,
                        "recommended_action": rec_text,
                        "hold_sec": opt["hold_sec"],
                        "wait_before_sec": opt["wait_before_sec"],
                        "wait_after_sec": opt["wait_after_sec"],
                        "est_wait_reduction_pct": opt["est_wait_reduction_pct"],
                        "net_pax_min_saved": opt["net_pax_min_saved"],
                    },
                }
            )
        else:
            pairs.discard(pair_key)

        outputs.append(_compute_route_metrics(route_id, ts))
        return outputs

    return outputs
