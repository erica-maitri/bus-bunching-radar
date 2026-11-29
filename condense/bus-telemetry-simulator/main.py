#!/usr/bin/env python3
"""bus-telemetry-simulator - Condense INPUT connector.

Simulates eight buses on two circular Bengaluru routes and streams GPS,
passenger-load and traffic-event telemetry into Kafka.

The simulator is deterministic given a seeded ``random.Random`` instance and an
injectable clock, which keeps the unit tests hermetic (no broker, no wall clock).
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import signal
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from aiokafka import AIOKafkaProducer

LOG = logging.getLogger("bus-telemetry-simulator")

# --------------------------------------------------------------------------- #
# Simulation constants
# --------------------------------------------------------------------------- #
ROUTE_LENGTH_M = 8000.0
STOP_COUNT = 8
BASE_SPEED_KMH = 24.0
KMH_TO_MPS = 1000.0 / 3600.0
BUS_CAPACITY = 60

JAM_BUS_ID = "B13"
JAM_SLOW_KMH = 2.2
JAM_SLOW_MIN_M = 1900.0
JAM_SLOW_MAX_M = 2700.0
JAM_FAST_BUS_ID = "B14"
JAM_FAST_KMH = 46.0

JAM_EVENT: Dict[str, Any] = {
    "event_id": "TE-JAM-R1S3",
    "route_id": "R1",
    "stop_id": "R1-S3",
    "delay_sec": 180,
    "severity": "HIGH",
    "active": True,
}

# bus_id -> (route_id, start position in metres)
BUS_START: Dict[str, Tuple[str, float]] = {
    "B11": ("R1", 5800.0),
    "B12": ("R1", 3800.0),
    "B13": ("R1", 1800.0),
    "B14": ("R1", 7800.0),
    "B21": ("R2", 0.0),
    "B22": ("R2", 2000.0),
    "B23": ("R2", 4000.0),
    "B24": ("R2", 6000.0),
}

# Route endpoints (first and last stop) used to interpolate the 8 stop coords.
ROUTE_ENDPOINTS: Dict[str, Tuple[Tuple[float, float], Tuple[float, float]]] = {
    "R1": ((12.9716, 77.5946), (12.9685, 77.5990)),
    "R2": ((12.9660, 77.5810), (12.9635, 77.6010)),
}

GPS_TOPIC_KIND = "gps"
LOAD_TOPIC_KIND = "load"
TRAFFIC_TOPIC_KIND = "traffic"


class ConfigError(RuntimeError):
    """Raised when the runtime environment is not usable."""


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Config:
    broker_url: str
    security_protocol: str
    sasl_mechanism: str
    sasl_username: str
    sasl_password: str
    gps_topic: str
    load_topic: str
    traffic_topic: str
    tick_sec: float
    inject_jam: bool
    jam_after_sec: float

    @classmethod
    def from_env(cls, env: Optional[Dict[str, str]] = None) -> "Config":
        env = dict(os.environ if env is None else env)

        missing = [
            name
            for name in ("KAFKA_BROKER_URL", "KAFKA_SASL_USERNAME", "KAFKA_SASL_PASSWORD")
            if not str(env.get(name, "")).strip()
        ]
        if missing:
            raise ConfigError(
                "missing required environment variable(s): " + ", ".join(missing)
            )

        tick_sec = _parse_float(env, "TICK_SEC", 2.0)
        if tick_sec <= 0:
            raise ConfigError("TICK_SEC must be greater than 0")

        jam_after_sec = _parse_float(env, "JAM_AFTER_SEC", 20.0)
        if jam_after_sec < 0:
            raise ConfigError("JAM_AFTER_SEC must be greater than or equal to 0")

        return cls(
            broker_url=env["KAFKA_BROKER_URL"].strip(),
            security_protocol=_text(env, "KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
            sasl_mechanism=_text(env, "KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
            sasl_username=env["KAFKA_SASL_USERNAME"].strip(),
            sasl_password=env["KAFKA_SASL_PASSWORD"],
            gps_topic=_text(env, "GPS_TOPIC", "zuban-kesari_gps_raw"),
            load_topic=_text(env, "LOAD_TOPIC", "zuban-kesari_load_raw"),
            traffic_topic=_text(env, "TRAFFIC_TOPIC", "zuban-kesari_traffic_events"),
            tick_sec=tick_sec,
            inject_jam=_parse_bool(env, "INJECT_JAM", False),
            jam_after_sec=jam_after_sec,
        )


def _text(env: Dict[str, str], name: str, default: str) -> str:
    value = str(env.get(name, "")).strip()
    return value or default


def _parse_float(env: Dict[str, str], name: str, default: float) -> float:
    raw = str(env.get(name, "")).strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from exc


def _parse_bool(env: Dict[str, str], name: str, default: bool) -> bool:
    raw = str(env.get(name, "")).strip().lower()
    if not raw:
        return default
    if raw in {"true", "1", "yes", "on"}:
        return True
    if raw in {"false", "0", "no", "off"}:
        return False
    raise ConfigError(f"{name} must be a boolean, got {raw!r}")


# --------------------------------------------------------------------------- #
# Route / stop model
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Stop:
    stop_id: str
    lat: float
    lon: float
    position_m: float


@dataclass(frozen=True)
class Route:
    route_id: str
    length_m: float
    stops: Tuple[Stop, ...]

    @property
    def stop_spacing_m(self) -> float:
        return self.length_m / len(self.stops)

    def stop_at(self, position_m: float) -> Stop:
        """Nearest stop for a position on the loop."""
        index = int((position_m % self.length_m) // self.stop_spacing_m)
        return self.stops[index % len(self.stops)]

    def position_to_latlon(self, position_m: float) -> Tuple[float, float]:
        """Interpolate a lat/lon between the two stops surrounding a position."""
        pos = position_m % self.length_m
        index = int(pos // self.stop_spacing_m)
        frac = (pos - index * self.stop_spacing_m) / self.stop_spacing_m
        start = self.stops[index % len(self.stops)]
        end = self.stops[(index + 1) % len(self.stops)]
        lat = start.lat + (end.lat - start.lat) * frac
        lon = start.lon + (end.lon - start.lon) * frac
        return round(lat, 6), round(lon, 6)


def _interpolate_stops(
    route_id: str,
    start: Tuple[float, float],
    end: Tuple[float, float],
    count: int = STOP_COUNT,
    length_m: float = ROUTE_LENGTH_M,
) -> Tuple[Stop, ...]:
    stops: List[Stop] = []
    for index in range(count):
        frac = index / (count - 1)
        lat = start[0] + (end[0] - start[0]) * frac
        lon = start[1] + (end[1] - start[1]) * frac
        stops.append(
            Stop(
                stop_id=f"{route_id}-S{index + 1}",
                lat=round(lat, 6),
                lon=round(lon, 6),
                position_m=index * (length_m / count),
            )
        )
    return tuple(stops)


def build_routes() -> Dict[str, Route]:
    routes: Dict[str, Route] = {}
    for route_id, (start, end) in ROUTE_ENDPOINTS.items():
        routes[route_id] = Route(
            route_id=route_id,
            length_m=ROUTE_LENGTH_M,
            stops=_interpolate_stops(route_id, start, end),
        )
    return routes


# --------------------------------------------------------------------------- #
# Bus model
# --------------------------------------------------------------------------- #
@dataclass
class Bus:
    bus_id: str
    route_id: str
    position_m: float
    speed_kmh: float = BASE_SPEED_KMH
    passengers: int = 0
    capacity: int = BUS_CAPACITY


def build_buses(rng: random.Random) -> List[Bus]:
    return [
        Bus(
            bus_id=bus_id,
            route_id=route_id,
            position_m=position_m,
            passengers=rng.randint(5, 40),
        )
        for bus_id, (route_id, position_m) in BUS_START.items()
    ]


# --------------------------------------------------------------------------- #
# Simulator
# --------------------------------------------------------------------------- #
Message = Tuple[str, str, Dict[str, Any]]


class Simulator:
    """Advances the fleet and produces Kafka messages for each tick."""

    def __init__(
        self,
        routes: Dict[str, Route],
        buses: Sequence[Bus],
        *,
        seq_start: int,
        tick_sec: float,
        inject_jam: bool,
        jam_after_sec: float,
        rng: Optional[random.Random] = None,
        clock: Optional[Callable[[], datetime]] = None,
    ) -> None:
        self.routes = routes
        self.buses = list(buses)
        self.seq = int(seq_start)
        self.tick_sec = tick_sec
        self.inject_jam = inject_jam
        self.jam_after_sec = jam_after_sec
        self.rng = rng if rng is not None else random.Random()
        self.clock = clock if clock is not None else (lambda: datetime.now(timezone.utc))
        self.elapsed = 0.0
        self.jam_active = False
        self._jam_event_sent = False

    # -- helpers ----------------------------------------------------------- #
    def next_seq(self) -> int:
        value = self.seq
        self.seq += 1
        return value

    def _ts(self) -> str:
        moment = self.clock()
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"

    def _speed_for(self, bus: Bus) -> float:
        if not self.jam_active:
            return BASE_SPEED_KMH
        if bus.bus_id == JAM_BUS_ID and JAM_SLOW_MIN_M <= bus.position_m <= JAM_SLOW_MAX_M:
            return JAM_SLOW_KMH
        if bus.bus_id == JAM_FAST_BUS_ID:
            return JAM_FAST_KMH
        return BASE_SPEED_KMH

    def _in_jam_band(self, bus: Bus) -> bool:
        return (
            self.jam_active
            and bus.bus_id == JAM_BUS_ID
            and JAM_SLOW_MIN_M <= bus.position_m <= JAM_SLOW_MAX_M
        )

    def _advance(self, bus: Bus, dt: float) -> None:
        bus.speed_kmh = self._speed_for(bus)
        route = self.routes[bus.route_id]
        bus.position_m = (bus.position_m + bus.speed_kmh * KMH_TO_MPS * dt) % route.length_m
        self._update_passengers(bus)

    def _update_passengers(self, bus: Bus) -> None:
        if self._in_jam_band(bus):
            # A stalled bus keeps picking up waiting passengers.
            bus.passengers = min(bus.capacity, bus.passengers + 1)
            return
        bus.passengers = max(0, min(bus.capacity, bus.passengers + self.rng.randint(-2, 2)))

    # -- payload builders -------------------------------------------------- #
    def _gps_payload(self, bus: Bus) -> Dict[str, Any]:
        route = self.routes[bus.route_id]
        lat, lon = route.position_to_latlon(bus.position_m)
        return {
            "bus_id": bus.bus_id,
            "route_id": bus.route_id,
            "ts": self._ts(),
            "seq": self.next_seq(),
            "lat": lat,
            "lon": lon,
            "speed_kmh": round(bus.speed_kmh, 2),
            "position_m": round(bus.position_m, 1),
            "stop_id": route.stop_at(bus.position_m).stop_id,
        }

    def _load_payload(self, bus: Bus) -> Dict[str, Any]:
        return {
            "bus_id": bus.bus_id,
            "route_id": bus.route_id,
            "ts": self._ts(),
            "seq": self.next_seq(),
            "passengers": bus.passengers,
            "capacity": bus.capacity,
        }

    def _traffic_payload(self) -> Dict[str, Any]:
        payload = dict(JAM_EVENT)
        payload["ts"] = self._ts()
        payload["seq"] = self.next_seq()
        return payload

    # -- public API -------------------------------------------------------- #
    def step(self, dt: float) -> List[Message]:
        """Advance the simulation by ``dt`` seconds and return messages to send."""
        self.elapsed += dt
        if self.inject_jam and not self.jam_active and self.elapsed >= self.jam_after_sec:
            self.jam_active = True
            LOG.info("traffic jam activated after %.1fs", self.elapsed)

        messages: List[Message] = []
        for bus in self.buses:
            self._advance(bus, dt)
            messages.append((GPS_TOPIC_KIND, bus.bus_id, self._gps_payload(bus)))
            messages.append((LOAD_TOPIC_KIND, bus.bus_id, self._load_payload(bus)))

        if self.jam_active and not self._jam_event_sent:
            self._jam_event_sent = True
            messages.append((TRAFFIC_TOPIC_KIND, JAM_EVENT["route_id"], self._traffic_payload()))

        return messages


def topic_for(cfg: Config, kind: str) -> str:
    return {
        GPS_TOPIC_KIND: cfg.gps_topic,
        LOAD_TOPIC_KIND: cfg.load_topic,
        TRAFFIC_TOPIC_KIND: cfg.traffic_topic,
    }[kind]


# --------------------------------------------------------------------------- #
# Kafka plumbing
# --------------------------------------------------------------------------- #
def build_producer(cfg: Config) -> AIOKafkaProducer:
    return AIOKafkaProducer(
        bootstrap_servers=cfg.broker_url,
        security_protocol=cfg.security_protocol,
        sasl_mechanism=cfg.sasl_mechanism,
        sasl_plain_username=cfg.sasl_username,
        sasl_plain_password=cfg.sasl_password,
        acks="all",
        enable_idempotence=True,
        value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8") if key is not None else None,
    )


async def run(
    cfg: Config,
    producer: Any,
    stop_event: asyncio.Event,
    sim: Simulator,
    sleep: Callable[[float], Any] = asyncio.sleep,
) -> None:
    """Publish telemetry until ``stop_event`` is set, then flush and close."""
    await producer.start()
    LOG.info(
        "producer started: gps=%s load=%s traffic=%s tick=%.1fs jam=%s",
        cfg.gps_topic,
        cfg.load_topic,
        cfg.traffic_topic,
        cfg.tick_sec,
        cfg.inject_jam,
    )
    ticks = 0
    try:
        while not stop_event.is_set():
            for kind, key, payload in sim.step(cfg.tick_sec):
                await producer.send_and_wait(topic_for(cfg, kind), value=payload, key=key)
            ticks += 1
            if ticks % 30 == 0:
                LOG.info("published %d ticks (elapsed=%.0fs)", ticks, sim.elapsed)
            await sleep(cfg.tick_sec)
    finally:
        await producer.stop()
        LOG.info("producer stopped after %d ticks", ticks)


# --------------------------------------------------------------------------- #
# Entrypoint
# --------------------------------------------------------------------------- #
def _configure_logging() -> None:
    level = os.environ.get("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


async def _amain(cfg: Config) -> None:
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:  # pragma: no cover - non-POSIX platforms
            signal.signal(sig, lambda *_: stop_event.set())

    rng = random.Random()
    sim = Simulator(
        build_routes(),
        build_buses(rng),
        seq_start=int(time.time()),
        tick_sec=cfg.tick_sec,
        inject_jam=cfg.inject_jam,
        jam_after_sec=cfg.jam_after_sec,
        rng=rng,
    )
    await run(cfg, build_producer(cfg), stop_event, sim)


def main(argv: Optional[Sequence[str]] = None) -> int:
    _configure_logging()
    try:
        cfg = Config.from_env()
    except ConfigError as exc:
        LOG.error("configuration error: %s", exc)
        return 2
    try:
        asyncio.run(_amain(cfg))
    except KeyboardInterrupt:  # pragma: no cover - interactive only
        LOG.info("interrupted")
    return 0


if __name__ == "__main__":
    sys.exit(main())
