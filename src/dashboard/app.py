"""Flask + SSE Control-Room Dispatcher Dashboard for Bus Bunching Radar.

Default mode consumes live topics from Zeliot Condense (Kafka):
  - zuban-kesari_positions_clean
  - zuban-kesari_load_raw
  - zuban-kesari_traffic_events
  - zuban-kesari_headway
  - zuban-kesari_bunching_alerts
  - zuban-kesari_eta_display
  - zuban-kesari_metrics

Optional `--demo` mode runs an in-process synthetic simulation for offline UI preview.
"""

import argparse
import json
import os
import sys
import threading
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from flask import Flask, Response, jsonify, render_template, request

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common.kafka_config import get_base_kafka_conf, group_name, topic_name
from src.generator.network import ROUTES, BusState, initial_buses, interpolate_lat_lon, step_bus
from src.pipeline.processor import BusBunchingPipeline, solve_optimal_hold, simulate_counterfactual

app = Flask(__name__, template_folder="templates")

_STATE_LOCK = threading.Lock()
_DEMO_JAM_ACTIVE = False
_MODE = "kafka"

_STATE: dict[str, Any] = {
    "mode": "kafka",
    "connected": False,
    "last_event_ts": None,
    "e2e_latency_ms": None,
    "buses": {},          # bus_id -> latest position + load
    "alerts": deque(maxlen=30),
    "acked": {},          # alert_id -> status
    "etas": {},           # stop_id -> latest eta dict
    "metrics": {},        # route_id -> latest metrics dict
    "traffic": {},        # route_id -> latest traffic event
    "headways": deque(maxlen=40),
}


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _snapshot() -> dict[str, Any]:
    with _STATE_LOCK:
        return {
            "mode": _STATE["mode"],
            "connected": _STATE["connected"],
            "demo_jam_active": _DEMO_JAM_ACTIVE,
            "last_event_ts": _STATE["last_event_ts"],
            "e2e_latency_ms": _STATE["e2e_latency_ms"],
            "routes": ROUTES,
            "buses": dict(_STATE["buses"]),
            "alerts": list(_STATE["alerts"]),
            "acked": dict(_STATE["acked"]),
            "etas": dict(_STATE["etas"]),
            "metrics": dict(_STATE["metrics"]),
            "traffic": dict(_STATE["traffic"]),
        }


def _compute_latency_ms(ts_str: str | None) -> int | None:
    if not ts_str:
        return None
    try:
        ev_epoch = datetime.fromisoformat(str(ts_str).replace("Z", "+00:00")).timestamp()
        return max(0, int(round((time.time() - ev_epoch) * 1000.0)))
    except ValueError:
        return None


def _apply_record(suffix: str, data: dict[str, Any]) -> None:
    with _STATE_LOCK:
        _STATE["last_event_ts"] = data.get("ts") or _utc_now()
        lat_ms = _compute_latency_ms(data.get("ts"))
        if lat_ms is not None and lat_ms < 600_000:
            _STATE["e2e_latency_ms"] = lat_ms
        _STATE["connected"] = True

        if suffix == "positions_clean":
            bus_id = data.get("bus_id")
            if bus_id:
                existing = _STATE["buses"].get(bus_id, {})
                existing.update(data)
                _STATE["buses"][bus_id] = existing

        elif suffix == "load_raw":
            bus_id = data.get("bus_id")
            if bus_id:
                existing = _STATE["buses"].get(bus_id, {"bus_id": bus_id, "route_id": data.get("route_id")})
                pax = int(data.get("passengers", 0))
                cap = max(1, int(data.get("capacity", 60)))
                existing["passengers"] = pax
                existing["capacity"] = cap
                existing["load_pct"] = min(100, max(0, int(round((pax / cap) * 100))))
                _STATE["buses"][bus_id] = existing

        elif suffix == "traffic_events":
            route_id = data.get("route_id")
            if route_id:
                _STATE["traffic"][route_id] = data

        elif suffix == "headway":
            _STATE["headways"].appendleft(data)

        elif suffix in ("bunching_alerts", "alerts_enriched"):
            # Only surface enriched alerts with recommendations on the control-room feed
            if data.get("recommended_action"):
                enriched_copy = dict(data)
                if "e2e_latency_ms" not in enriched_copy:
                    al_lat = _compute_latency_ms(data.get("ts"))
                    if al_lat is not None and al_lat < 600_000:
                        enriched_copy["e2e_latency_ms"] = al_lat
                _STATE["alerts"].appendleft(enriched_copy)

        elif suffix == "eta_display":
            stop_id = data.get("stop_id")
            if stop_id:
                _STATE["etas"][stop_id] = data

        elif suffix == "metrics":
            route_id = data.get("route_id")
            if route_id:
                _STATE["metrics"][route_id] = data


def _kafka_consumer_loop() -> None:
    from confluent_kafka import Consumer

    conf = get_base_kafka_conf()
    conf.update(
        {
            "group.id": group_name(f"dashboard_ui_{int(time.time())}"),
            "auto.offset.reset": "latest",
            "enable.auto.commit": False,
            "fetch.wait.max.ms": 200,
        }
    )
    suffixes = (
        "positions_clean",
        "load_raw",
        "traffic_events",
        "headway",
        "alerts_enriched",
        "eta_display",
        "metrics",
    )
    topic_map = {topic_name(s): s for s in suffixes}
    consumer = Consumer(conf)
    consumer.subscribe(list(topic_map.keys()))

    with _STATE_LOCK:
        _STATE["connected"] = True

    try:
        while True:
            msg = consumer.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                continue
            suffix = topic_map.get(msg.topic())
            if not suffix:
                continue
            try:
                payload = json.loads(msg.value().decode("utf-8"))
                _apply_record(suffix, payload)
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue
    finally:
        consumer.close()


def _demo_loop() -> None:
    """In-process synthetic simulation for offline UI verification (`--demo`)."""
    buses: list[BusState] = initial_buses()
    pipe = BusBunchingPipeline()
    sim_epoch = time.time()

    while True:
        sim_epoch += 2.0
        now_iso = datetime.fromtimestamp(sim_epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        if _DEMO_JAM_ACTIVE:
            _apply_record(
                "traffic_events",
                {
                    "event_id": "TE-JAM-R1S3",
                    "route_id": "R1",
                    "stop_id": "R1-S3",
                    "ts": now_iso,
                    "delay_sec": 180,
                    "severity": "HIGH",
                    "active": True,
                },
            )
            pipe.update_traffic({"route_id": "R1", "delay_sec": 180, "active": True})
        else:
            _apply_record("traffic_events", {"route_id": "R1", "active": False, "delay_sec": 0, "ts": now_iso})
            pipe.update_traffic({"route_id": "R1", "delay_sec": 0, "active": False})

        for bus in buses:
            step_bus(bus, 2.0, _DEMO_JAM_ACTIVE)
            lat, lon = interpolate_lat_lon(bus.route_id, bus.dist_m)
            load_rec = {
                "bus_id": bus.bus_id,
                "route_id": bus.route_id,
                "ts": now_iso,
                "passengers": bus.passengers,
                "capacity": bus.capacity,
            }
            _apply_record("load_raw", load_rec)
            pipe.update_load(load_rec)

            clean = pipe.clean_and_map(
                {
                    "bus_id": bus.bus_id,
                    "route_id": bus.route_id,
                    "ts": now_iso,
                    "lat": lat,
                    "lon": lon,
                    "speed_kmh": bus.speed_kmh,
                    "seq": bus.seq,
                }
            )
            if clean:
                _apply_record("positions_clean", clean)
                _apply_record(
                    "eta_display",
                    {
                        "route_id": clean["route_id"],
                        "stop_id": clean["next_stop_id"],
                        "bus_id": clean["bus_id"],
                        "ts": now_iso,
                        "eta_sec": max(15, int(1000.0 / max(2.0, clean["speed_kmh"] / 3.6))),
                        "load_pct": int(round((bus.passengers / bus.capacity) * 100)),
                        "bunched": False,
                    },
                )
                hw = pipe.compute_headway(clean)
                if hw:
                    _apply_record("headway", hw)
                    out = pipe.enrich_and_route(hw)
                    if out["alert"]:
                        _apply_record("bunching_alerts", out["alert"])
                    _apply_record("metrics", out["metrics"])

        time.sleep(1.0)


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/state")
def api_state():
    return jsonify(_snapshot())


@app.route("/api/alerts/<alert_id>/ack", methods=["POST"])
def api_ack_alert(alert_id: str):
    body = request.get_json(silent=True) or {}
    action = body.get("status", "DISPATCHED_ADVISORY")
    with _STATE_LOCK:
        _STATE["acked"][alert_id] = {
            "status": action,
            "ts": _utc_now(),
        }
    return jsonify({"ok": True, "alert_id": alert_id, "status": action})


@app.route("/api/briefing")
def api_briefing():
    """Off-critical-path dispatcher situation briefing."""
    snap = _snapshot()
    alerts = snap["alerts"]
    metrics = snap["metrics"]
    at_risk_routes = [
        rid for rid, m in metrics.items() if m.get("bunched_pairs", 0) > 0
    ]
    if not alerts:
        summary = (
            f"All monitored corridors ({len(ROUTES)} routes) are operating within normal "
            "headway bounds. No hold advisories active."
        )
    else:
        top = alerts[0]
        hw_s = int(round(float(top.get("actual_hw_sec") or 0)))
        lead_load = int(round(float(top.get("lead_load_pct") or 0)))
        wait_red = int(round(float(top.get("est_wait_reduction_pct") or 0)))
        summary = (
            f"{max(1, len(at_risk_routes))} route(s) at risk right now; worst is Route {top.get('route_id', '--')}. "
            f"Buses {top.get('lead_bus_id', '--')} and {top.get('trailing_bus_id', '--')} are {hw_s}s apart "
            f"(lead load {lead_load}%). Recommended: {top.get('recommended_action', '--')} "
            f"(modeled -{wait_red}% downstream wait)."
        )
    return jsonify({"ts": _utc_now(), "summary": summary, "at_risk_routes": at_risk_routes})


@app.route("/api/counterfactual")
def api_counterfactual():
    """Live 10-min Digital-Twin A/B rollout for the newest alert (or current worst pair)."""
    snap = _snapshot()
    alerts = snap["alerts"]
    if alerts:
        top = alerts[0]
        twin = top.get("counterfactual")
        if not twin:
            actual_hw = int(top.get("actual_hw_sec", 95))
            behind_hw = max(300, 600 - actual_hw)
            hold_sec = int(top.get("hold_sec", 150))
            twin = simulate_counterfactual(actual_hw, behind_hw, hold_sec)
        return jsonify({"has_alert": True, "alert_id": top["alert_id"], "route_id": top["route_id"], "hold_sec": top.get("hold_sec", 0), "twin": twin})
    return jsonify({"has_alert": False, "twin": simulate_counterfactual(300, 300, 0)})


@app.route("/api/demo/inject-jam", methods=["POST"])
def api_demo_inject_jam():
    global _DEMO_JAM_ACTIVE
    if _MODE != "demo":
        return jsonify({"error": "Only available in --demo mode; use run_generator.py --inject-jam in live mode."}), 400
    body = request.get_json(silent=True) or {}
    _DEMO_JAM_ACTIVE = bool(body.get("active", True))
    return jsonify({"ok": True, "demo_jam_active": _DEMO_JAM_ACTIVE})


@app.route("/stream")
def sse_stream():
    def event_gen():
        while True:
            payload = json.dumps(_snapshot())
            yield f"data: {payload}\n\n"
            time.sleep(1.0)

    return Response(event_gen(), mimetype="text/event-stream")


def main() -> int:
    global _MODE
    parser = argparse.ArgumentParser(description="Bus Bunching Radar Control-Room Dashboard")
    parser.add_argument("--port", type=int, default=int(os.getenv("FLASK_PORT", "5000")))
    parser.add_argument("--demo", action="store_true", help="Run local synthetic simulation instead of Kafka")
    args = parser.parse_args()

    _MODE = "demo" if args.demo else "kafka"
    with _STATE_LOCK:
        _STATE["mode"] = _MODE

    target = _demo_loop if args.demo else _kafka_consumer_loop
    t = threading.Thread(target=target, daemon=True)
    t.start()

    print(f"Bus Bunching Radar Dashboard running at http://127.0.0.1:{args.port} (mode={_MODE})")
    app.run(host="127.0.0.1", port=args.port, debug=False, threaded=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
