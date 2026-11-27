"""Real-time synthetic telemetry generator for Bus Bunching Radar.

Produces to:
  - zuban-kesari_gps_raw
  - zuban-kesari_load_raw
  - zuban-kesari_traffic_events

Use --inject-jam to trigger a traffic slowdown near R1-S3 (City Hall) so bus B13 stalls
and trailing bus B14 catches up, forming measurable bus bunching within ~2 minutes.
"""

import argparse
import json
import random
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from confluent_kafka import Producer

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common.kafka_config import get_base_kafka_conf, topic_name
from src.generator.network import (
    LOOP_DISTANCE_M,
    NORMAL_SPEED_KMH,
    BusState,
    initial_buses,
    interpolate_lat_lon,
)

_RUNNING = True


def _handle_sigint(signum, frame):
    global _RUNNING
    _RUNNING = False


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _delivery_cb(err, msg):
    if err is not None:
        print(f"[DELIVERY ERROR] {msg.topic()}: {err}", file=sys.stderr)


def _loop_gap_m(lead_dist: float, trail_dist: float) -> float:
    return (lead_dist - trail_dist) % LOOP_DISTANCE_M


def _step_bus(bus: BusState, dt_sec: float, jam_active: bool) -> None:
    if jam_active and bus.route_id == "R1":
        # Jam zone around R1-S3 (City Hall: 1900 m .. 2700 m) slows lead bus B13 sharply
        in_jam_zone = 1900.0 <= bus.dist_m <= 2700.0
        if bus.bus_id == "B13" and in_jam_zone:
            bus.speed_kmh = round(random.uniform(1.5, 3.0), 1)
            bus.passengers = min(bus.capacity, bus.passengers + random.choice([0, 1, 2]))
        elif bus.bus_id == "B14":
            # Trailing bus catches green waves and picks up fewer riders left behind by B13
            bus.speed_kmh = round(random.uniform(37.0, 41.0), 1)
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


def main() -> int:
    parser = argparse.ArgumentParser(description="Synthetic bus telemetry Kafka producer")
    parser.add_argument("--tick-sec", type=float, default=2.0, help="Emit interval in seconds (default: 2.0)")
    parser.add_argument("--inject-jam", action="store_true", help="Inject traffic jam at R1-S3 to form bunching in ~2 min")
    parser.add_argument("--jam-after-sec", type=float, default=4.0, help="Delay before jam starts when --inject-jam is set")
    parser.add_argument("--bad-gps-rate", type=float, default=0.03, help="Fraction of noisy/bad GPS pings for cleaning test")
    parser.add_argument("--max-ticks", type=int, default=0, help="Stop after N ticks (0 = run until Ctrl+C)")
    args = parser.parse_args()

    signal.signal(signal.SIGINT, _handle_sigint)

    conf = get_base_kafka_conf()
    conf["client.id"] = "zuban-kesari-generator"
    producer = Producer(conf)

    gps_topic = topic_name("gps_raw")
    load_topic = topic_name("load_raw")
    traffic_topic = topic_name("traffic_events")

    buses = initial_buses()
    bus_by_id = {b.bus_id: b for b in buses}
    start_ts = time.monotonic()
    last_jam_emit = 0.0
    jam_announced = False
    tick_count = 0

    print(
        f"Streaming 8 buses -> {gps_topic}, {load_topic}, {traffic_topic} "
        f"(tick={args.tick_sec}s, inject_jam={args.inject_jam})"
    )

    try:
        while _RUNNING:
            tick_count += 1
            elapsed = time.monotonic() - start_ts
            jam_active = args.inject_jam and elapsed >= args.jam_after_sec
            now_iso = _utc_now()

            if jam_active and (not jam_announced or time.monotonic() - last_jam_emit >= 10.0):
                event = {
                    "event_id": "TE-JAM-R1S3",
                    "route_id": "R1",
                    "stop_id": "R1-S3",
                    "ts": now_iso,
                    "delay_sec": 180,
                    "severity": "HIGH",
                    "active": True,
                }
                producer.produce(
                    traffic_topic,
                    key="R1",
                    value=json.dumps(event),
                    callback=_delivery_cb,
                )
                last_jam_emit = time.monotonic()
                if not jam_announced:
                    jam_announced = True
                    print(f"[{now_iso}] >>> INJECTED TRAFFIC JAM at R1-S3 (City Hall, delay=180s)")

            for bus in buses:
                _step_bus(bus, args.tick_sec, jam_active)
                lat, lon = interpolate_lat_lon(bus.route_id, bus.dist_m)

                gps_payload = {
                    "bus_id": bus.bus_id,
                    "route_id": bus.route_id,
                    "ts": now_iso,
                    "lat": lat,
                    "lon": lon,
                    "speed_kmh": bus.speed_kmh,
                    "seq": bus.seq,
                }
                producer.produce(
                    gps_topic,
                    key=bus.bus_id,
                    value=json.dumps(gps_payload),
                    callback=_delivery_cb,
                )

                # Occasional bad/duplicate GPS ping for Condense App 1 validation testing
                if random.random() < args.bad_gps_rate:
                    corrupt = dict(gps_payload)
                    if random.random() < 0.5:
                        corrupt["lat"] = 999.0  # Out-of-bounds GPS
                    # Else exact duplicate seq
                    producer.produce(
                        gps_topic,
                        key=bus.bus_id,
                        value=json.dumps(corrupt),
                        callback=_delivery_cb,
                    )

                load_payload = {
                    "bus_id": bus.bus_id,
                    "route_id": bus.route_id,
                    "ts": now_iso,
                    "passengers": bus.passengers,
                    "capacity": bus.capacity,
                }
                producer.produce(
                    load_topic,
                    key=bus.bus_id,
                    value=json.dumps(load_payload),
                    callback=_delivery_cb,
                )

            producer.poll(0)

            gap_14_13 = _loop_gap_m(bus_by_id["B13"].dist_m, bus_by_id["B14"].dist_m)
            est_hw_sec = int(gap_14_13 / (NORMAL_SPEED_KMH * 1000.0 / 3600.0))
            print(
                f"[{now_iso}] t={int(elapsed):3d}s | "
                f"B13={int(bus_by_id['B13'].dist_m):4d}m ({bus_by_id['B13'].passengers}/60) | "
                f"B14={int(bus_by_id['B14'].dist_m):4d}m ({bus_by_id['B14'].passengers}/60) | "
                f"gap={int(gap_14_13):4d}m (~{est_hw_sec:3d}s hw)"
            )

            if args.max_ticks > 0 and tick_count >= args.max_ticks:
                break

            time.sleep(args.tick_sec)
    finally:
        print("Flushing Kafka producer...")
        remaining = producer.flush(5)
        if remaining > 0:
            print(
                f"ERROR: {remaining} message(s) NOT delivered to Kafka. "
                "Check network/hotspot access to port 9093.",
                file=sys.stderr,
            )
            return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
