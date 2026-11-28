"""Pure, Kafka-free transform logic for the ``bus-enrich-score-route`` connector.

Everything in this module is deterministic and free of I/O so it can be unit
tested without a broker. The Kafka wiring lives in ``main.py``.

IMPORTANT NOTES
---------------
* All state held by :class:`TransformState` is **in-memory only**. It is lost on
  every restart / pod reschedule, so the first messages after a restart are
  processed against a cold cache (no load, no traffic delay, no headway
  history). Nothing is persisted to disk.
* The Osuna-Newell wait model used here assumes **random passenger arrivals**
  (Poisson arrivals, exponentially distributed wait times). It is an
  approximation of average passenger wait, not a schedule-based prediction.
* ``hold_sec`` is a **heuristic** hold recommendation, not an optimised value.
"""

from __future__ import annotations

import os
import statistics
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, Mapping, Optional, Tuple

# Number of equally spaced stops around the loop.
NUM_STOPS = 8

# Conversion used when a traffic message only carries ``delay_factor`` instead
# of ``delay_sec``: a factor of 1.0 means "no delay", and every 1.0 above that
# is treated as DELAY_FACTOR_TO_SEC seconds of delay.
DELAY_FACTOR_TO_SEC = 300.0

# Reference delay (seconds) that saturates the traffic component of the score.
TRAFFIC_SCORE_SATURATION_SEC = 300.0


class ConfigError(RuntimeError):
    """Raised when a required environment variable is missing or invalid."""


def _clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def _as_float(value: Any) -> Optional[float]:
    """Best-effort float conversion; returns ``None`` when not convertible."""
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


@dataclass(frozen=True)
class Config:
    """Runtime configuration, sourced entirely from environment variables."""

    kafka_broker_url: str
    security_protocol: str
    sasl_mechanism: str
    sasl_username: str
    sasl_password: str
    consumer_group: str
    alerts_topic: str
    enriched_alerts_topic: str
    headway_topic: str
    positions_topic: str
    load_topic: str
    traffic_topic: str
    eta_topic: str
    metrics_topic: str
    loop_length_m: float
    bus_speed_mps: float
    min_speed_mps: float
    emit_interval_sec: float

    @property
    def input_topics(self) -> Tuple[str, ...]:
        return (
            self.alerts_topic,
            self.headway_topic,
            self.positions_topic,
            self.load_topic,
            self.traffic_topic,
        )

    @classmethod
    def from_env(cls, env: Optional[Mapping[str, str]] = None) -> "Config":
        """Build a config from ``env`` (defaults to ``os.environ``).

        Fails fast with :class:`ConfigError` when a required variable is absent.
        """
        source: Mapping[str, str] = os.environ if env is None else env

        def get(name: str, default: Optional[str] = None, required: bool = False) -> str:
            value = source.get(name, default)
            if required and (value is None or str(value).strip() == ""):
                raise ConfigError(f"Missing required environment variable: {name}")
            return "" if value is None else str(value)

        def get_float(name: str, default: str) -> float:
            raw = get(name, default)
            try:
                return float(raw)
            except (TypeError, ValueError) as exc:
                raise ConfigError(f"Environment variable {name} must be numeric, got {raw!r}") from exc

        return cls(
            kafka_broker_url=get("KAFKA_BROKER_URL", required=True),
            security_protocol=get("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
            sasl_mechanism=get("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
            sasl_username=get("KAFKA_SASL_USERNAME", required=True),
            sasl_password=get("KAFKA_SASL_PASSWORD", required=True),
            consumer_group=get("CONSUMER_GROUP", "zuban-kesari_app3_enrich", required=True),
            alerts_topic=get("ALERTS_TOPIC", "zuban-kesari_bunching_alerts"),
            enriched_alerts_topic=get("ENRICHED_ALERTS_TOPIC", "zuban-kesari_alerts_enriched"),
            headway_topic=get("HEADWAY_TOPIC", "zuban-kesari_headway"),
            positions_topic=get("POSITIONS_TOPIC", "zuban-kesari_positions_clean"),
            load_topic=get("LOAD_TOPIC", "zuban-kesari_load_raw"),
            traffic_topic=get("TRAFFIC_TOPIC", "zuban-kesari_traffic_events"),
            eta_topic=get("ETA_TOPIC", "zuban-kesari_eta_display"),
            metrics_topic=get("METRICS_TOPIC", "zuban-kesari_metrics"),
            loop_length_m=get_float("LOOP_LENGTH_M", "8000"),
            bus_speed_mps=get_float("BUS_SPEED_MPS", "6.667"),
            min_speed_mps=get_float("MIN_SPEED_MPS", "1.0"),
            emit_interval_sec=get_float("EMIT_INTERVAL_SEC", "2"),
        )


# --------------------------------------------------------------------------- #
# Osuna-Newell wait model (random-arrival assumption)
# --------------------------------------------------------------------------- #
def osuna_newell_avg_wait(avg_hw_sec: float, cv: float) -> float:
    """Average passenger wait for random arrivals: ``(H/2) * (1 + cv^2)``."""
    if avg_hw_sec is None or avg_hw_sec <= 0:
        return 0.0
    return (avg_hw_sec / 2.0) * (1.0 + (cv or 0.0) ** 2)


def osuna_newell_wait_reduction_pct(avg_hw_sec: float, cv: float) -> int:
    """Wait reduction (%) from de-bunching, strictly via Osuna-Newell.

    ``before`` is the current (bunched) average wait and ``after`` is the
    perfectly regular case (``cv == 0``). Returns 0 when ``before <= 0``.
    """
    before = osuna_newell_avg_wait(avg_hw_sec, cv)
    if before <= 0:
        return 0
    after = avg_hw_sec / 2.0
    return int(round(max(0.0, (1.0 - after / before) * 100.0)))


# --------------------------------------------------------------------------- #
# Geometry helpers
# --------------------------------------------------------------------------- #
def compute_next_stop(
    route_id: str,
    route_pos_pct: float,
    loop_length_m: float,
    num_stops: int = NUM_STOPS,
) -> Tuple[str, float]:
    """Return ``(next_stop_id, distance_to_next_stop_m)`` for a loop position.

    Stops are equally spaced: ``stop_len = loop_length_m / num_stops``.
    """
    stop_len = loop_length_m / num_stops
    dist_along = (float(route_pos_pct) / 100.0) * loop_length_m
    dist_to_next = stop_len - (dist_along % stop_len)
    index = int(dist_along // stop_len) + 1
    if index > num_stops:
        index = 1
    return f"{route_id}-S{index}", dist_to_next


def compute_eta_sec(
    dist_to_next_m: float,
    speed_kmh: Optional[float],
    fallback_speed_mps: float,
    min_speed_mps: float,
) -> int:
    """ETA in whole seconds, floored at ``min_speed_mps`` to avoid division blow-ups."""
    if speed_kmh is not None:
        speed_mps = float(speed_kmh) / 3.6
    else:
        speed_mps = float(fallback_speed_mps)
    speed_mps = max(speed_mps, float(min_speed_mps))
    return int(round(dist_to_next_m / speed_mps))


# --------------------------------------------------------------------------- #
# Stateful transform
# --------------------------------------------------------------------------- #
class TransformState:
    """In-memory state machine for the connector.

    Each ``handle_*`` method takes a decoded payload and returns the record that
    should be produced (or ``None`` when nothing should be emitted). The caller
    is responsible for actually writing to Kafka, which keeps this class fully
    unit-testable.
    """

    def __init__(self, config: Config, clock: Callable[[], float] = time.monotonic) -> None:
        self.config = config
        self._clock = clock
        # bus_id -> load percentage
        self.load_by_bus: Dict[str, float] = {}
        # route_id -> active traffic delay in seconds
        self.traffic_delay_by_route: Dict[str, float] = {}
        # route_id -> set of bus_ids seen on POSITIONS_TOPIC
        self.active_buses_by_route: Dict[str, set] = {}
        # (route_id, bus_id) -> {"actual_hw_sec": float|None, "bunched": bool}
        self.headway_by_route_bus: Dict[Tuple[str, str], Dict[str, Any]] = {}
        # bus_id -> last known position record
        self.position_by_bus: Dict[str, Dict[str, Any]] = {}
        # throttle bookkeeping (monotonic timestamps)
        self._last_eta_emit: Dict[str, float] = {}
        self._last_metrics_emit: Dict[str, float] = {}

    # -- helpers ---------------------------------------------------------- #
    @staticmethod
    def _ts(payload: Mapping[str, Any]) -> Any:
        ts = payload.get("ts")
        return int(time.time()) if ts is None else ts

    def _is_bunched(self, route_id: str, bus_id: str) -> bool:
        entry = self.headway_by_route_bus.get((route_id, bus_id))
        return bool(entry and entry.get("bunched"))

    def _throttled(self, store: Dict[str, float], route_id: str) -> bool:
        """Return True when an emit for ``route_id`` must be suppressed."""
        now = self._clock()
        last = store.get(route_id)
        if last is not None and (now - last) < self.config.emit_interval_sec:
            return True
        store[route_id] = now
        return False

    # -- LOAD_TOPIC ------------------------------------------------------- #
    def handle_load(self, payload: Mapping[str, Any]) -> None:
        """Cache ``load_pct`` per bus, deriving it from passengers/capacity if absent."""
        bus_id = payload.get("bus_id")
        if bus_id is None:
            return
        load_pct = _as_float(payload.get("load_pct"))
        if load_pct is None:
            passengers = _as_float(payload.get("passengers"))
            if passengers is None:
                return
            capacity = _as_float(payload.get("capacity")) or 0.0
            load_pct = round(passengers / max(1.0, capacity) * 100.0, 1)
        self.load_by_bus[str(bus_id)] = float(load_pct)

    # -- TRAFFIC_TOPIC ---------------------------------------------------- #
    def handle_traffic(self, payload: Mapping[str, Any]) -> None:
        """Cache the active traffic delay (seconds) per route."""
        route_id = payload.get("route_id")
        if route_id is None:
            return
        if payload.get("active") is False:
            # Inactive traffic event: ignore the message entirely.
            return
        delay_sec = _as_float(payload.get("delay_sec"))
        if delay_sec is None:
            delay_factor = _as_float(payload.get("delay_factor"))
            if delay_factor is None:
                return
            delay_sec = max(0.0, delay_factor - 1.0) * DELAY_FACTOR_TO_SEC
        self.traffic_delay_by_route[str(route_id)] = float(delay_sec)

    # -- POSITIONS_TOPIC -------------------------------------------------- #
    def handle_positions(self, payload: Mapping[str, Any]) -> Optional[Dict[str, Any]]:
        """Track active buses and emit a throttled ETA record for the route."""
        route_id = payload.get("route_id")
        bus_id = payload.get("bus_id")
        if route_id is None or bus_id is None:
            return None
        route_id = str(route_id)
        bus_id = str(bus_id)
        self.active_buses_by_route.setdefault(route_id, set()).add(bus_id)

        route_pos_pct = _as_float(payload.get("route_pos_pct"))
        if route_pos_pct is None:
            return None

        speed_kmh = _as_float(payload.get("speed_kmh"))
        stop_id, dist_to_next = compute_next_stop(route_id, route_pos_pct, self.config.loop_length_m)
        eta_sec = compute_eta_sec(
            dist_to_next,
            speed_kmh,
            self.config.bus_speed_mps,
            self.config.min_speed_mps,
        )

        self.position_by_bus[bus_id] = {
            "route_id": route_id,
            "route_pos_pct": route_pos_pct,
            "speed_kmh": speed_kmh,
            "ts": payload.get("ts"),
        }

        if self._throttled(self._last_eta_emit, route_id):
            return None

        return {
            "route_id": route_id,
            "stop_id": stop_id,
            "bus_id": bus_id,
            "ts": self._ts(payload),
            "eta_sec": eta_sec,
            "load_pct": self.load_by_bus.get(bus_id),
            "bunched": self._is_bunched(route_id, bus_id),
        }

    # -- HEADWAY_TOPIC ---------------------------------------------------- #
    def handle_headway(self, payload: Mapping[str, Any]) -> Optional[Dict[str, Any]]:
        """Store latest headway per (route, bus) and emit throttled route metrics."""
        route_id = payload.get("route_id")
        bus_id = payload.get("bus_id")
        if route_id is None or bus_id is None:
            return None
        route_id = str(route_id)
        bus_id = str(bus_id)
        self.headway_by_route_bus[(route_id, bus_id)] = {
            "actual_hw_sec": _as_float(payload.get("actual_hw_sec")),
            "bunched": bool(payload.get("bunched", False)),
        }
        if self._throttled(self._last_metrics_emit, route_id):
            return None
        return self.route_metrics(route_id, self._ts(payload))

    def route_metrics(self, route_id: str, ts: Any) -> Dict[str, Any]:
        """Aggregate headway statistics for a route (Osuna-Newell average wait)."""
        headways = [
            entry["actual_hw_sec"]
            for (rid, _bus), entry in self.headway_by_route_bus.items()
            if rid == route_id and entry.get("actual_hw_sec") is not None
        ]
        avg_hw = statistics.fmean(headways) if headways else 0.0
        if len(headways) >= 2 and avg_hw > 0:
            cv = statistics.pstdev(headways) / avg_hw
        else:
            cv = 0.0
        bunched_pairs = sum(
            1
            for (rid, _bus), entry in self.headway_by_route_bus.items()
            if rid == route_id and entry.get("bunched")
        )
        return {
            "route_id": route_id,
            "ts": ts,
            "active_buses": len(self.active_buses_by_route.get(route_id, ())),
            "avg_headway_sec": round(avg_hw, 2),
            "headway_cv": round(cv, 4),
            "bunched_pairs": bunched_pairs,
            "avg_wait_sec": int(round(osuna_newell_avg_wait(avg_hw, cv))),
        }

    # -- ALERTS_TOPIC ----------------------------------------------------- #
    def handle_alerts(self, payload: Mapping[str, Any]) -> Optional[Dict[str, Any]]:
        """Enrich a bunching alert, or return ``None`` when it must be skipped.

        Safety-net skip guard: any message already carrying ``enriched: true``
        or a ``severity_score`` is dropped, so the connector can never loop on
        its own output.
        """
        if payload.get("enriched") is True or "severity_score" in payload:
            return None

        route_id = payload.get("route_id")
        if route_id is None:
            return None
        route_id = str(route_id)

        lead_bus_id = payload.get("lead_bus_id")
        trailing_bus_id = payload.get("trailing_bus_id")
        lead_load = self.load_by_bus.get(str(lead_bus_id)) if lead_bus_id is not None else None
        trailing_load = self.load_by_bus.get(str(trailing_bus_id)) if trailing_bus_id is not None else None
        delay_sec = float(self.traffic_delay_by_route.get(route_id, 0.0))

        scheduled_hw = _as_float(payload.get("scheduled_hw_sec"))
        actual_hw = _as_float(payload.get("actual_hw_sec"))

        severity_score = self.severity_score(scheduled_hw, actual_hw, lead_load, trailing_load, delay_sec)
        severity = "CRITICAL" if severity_score >= 75 else "HIGH" if severity_score >= 50 else "WARN"

        # Heuristic hold recommendation: half the headway deficit, clamped to
        # [60s, 240s]. Not an optimised value.
        hold_sec = 0
        if scheduled_hw is not None and actual_hw is not None:
            hold_sec = int(max(60.0, min(240.0, 0.5 * (scheduled_hw - actual_hw))))

        metrics = self.route_metrics(route_id, self._ts(payload))
        est_wait_reduction_pct = osuna_newell_wait_reduction_pct(
            metrics["avg_headway_sec"], metrics["headway_cv"]
        )

        next_stop_id = self._next_stop_for_alert(route_id, trailing_bus_id, payload)
        recommended_action = (
            f"Hold bus {trailing_bus_id} for {round(hold_sec / 60.0, 1)} min "
            f"at next stop {next_stop_id}"
        )

        enriched = dict(payload)
        enriched.update(
            {
                "alert_id": payload.get("alert_id"),
                "lead_load_pct": lead_load,
                "trailing_load_pct": trailing_load,
                "traffic_delay_sec": delay_sec,
                "severity_score": severity_score,
                "severity": severity,
                "hold_sec": hold_sec,
                "est_wait_reduction_pct": est_wait_reduction_pct,
                "recommended_action": recommended_action,
                "enriched": True,
            }
        )
        return enriched

    def _next_stop_for_alert(
        self,
        route_id: str,
        trailing_bus_id: Any,
        payload: Mapping[str, Any],
    ) -> Optional[str]:
        pos = self.position_by_bus.get(str(trailing_bus_id)) if trailing_bus_id is not None else None
        route_pos_pct = None
        if pos is not None:
            route_pos_pct = pos.get("route_pos_pct")
        if route_pos_pct is None:
            route_pos_pct = _as_float(payload.get("route_pos_pct"))
        if route_pos_pct is None:
            return None
        stop_id, _ = compute_next_stop(route_id, route_pos_pct, self.config.loop_length_m)
        return stop_id

    @staticmethod
    def severity_score(
        scheduled_hw_sec: Optional[float],
        actual_hw_sec: Optional[float],
        lead_load_pct: Optional[float],
        trailing_load_pct: Optional[float],
        delay_sec: float,
    ) -> int:
        """Heuristic 0..100 severity score.

        Weighted blend of three signals:
          * headway deficit vs schedule  -> up to 40 points
          * worst of the two bus loads   -> up to 30 points
          * active traffic delay         -> up to 30 points
        """
        score = 0.0
        if scheduled_hw_sec and scheduled_hw_sec > 0 and actual_hw_sec is not None:
            gap_ratio = (scheduled_hw_sec - actual_hw_sec) / scheduled_hw_sec
            score += 40.0 * _clamp(gap_ratio, 0.0, 1.0)
        loads = [l for l in (lead_load_pct, trailing_load_pct) if l is not None]
        if loads:
            score += 30.0 * _clamp(max(loads) / 100.0, 0.0, 1.0)
        score += 30.0 * _clamp(float(delay_sec or 0.0) / TRAFFIC_SCORE_SATURATION_SEC, 0.0, 1.0)
        return int(round(_clamp(score, 0.0, 100.0)))
