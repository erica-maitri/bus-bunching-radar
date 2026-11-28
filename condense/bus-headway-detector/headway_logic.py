"""Pure, Kafka-free domain logic for the bus headway / bunching detector.

This module contains all the computation that decides the *actual* headway
between two buses on a route and whether they are bunched. It deliberately has
no Kafka, network, or filesystem dependencies so it can be unit-tested in
isolation.

Distance model
--------------
Distances along the route are derived purely from the ``route_pos_pct`` field
(0-100) reported by the bus:

    dist_m = (float(route_pos_pct) / 100.0) * LOOP_LENGTH_M

We do **not** project lat/lon onto the route geometry. The route is modelled as
a closed loop of ``LOOP_LENGTH_M`` metres, so all distance differences use
modulo arithmetic: ``(a - b) % LOOP_LENGTH_M``.

State
-----
All state is held in memory and is therefore **lost on restart**. After a
restart the detector simply re-learns the last observed position of each bus on
the next message.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, Optional, Tuple

logger = logging.getLogger(__name__)


def _iso_utc(ts: float) -> str:
    """Render epoch seconds as an ISO-8601 UTC string.

    Example: ``1000.0`` -> ``"1970-01-01T00:16:40Z"``.
    """
    return (
        datetime.fromtimestamp(float(ts), tz=timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )

# Bunching threshold: a bus is "bunched" when its actual headway is less than
# 40% of the scheduled headway.
BUNCHED_RATIO_THRESHOLD = 0.40

# A "large gap" alert fires when the time gap ahead of the lead bus exceeds
# 160% of the scheduled headway.
GAP_AHEAD_RATIO_THRESHOLD = 1.6


@dataclass(frozen=True)
class PositionRecord:
    """Latest known state of a single bus on a route.

    ``stop_ts`` records the timestamp at which this bus was last seen *at a
    stop*, which is what powers the stop-arrival headway delta. It is ``None``
    until the bus is observed with ``at_stop`` true.
    """

    bus_id: str
    ts: float
    dist_m: float
    route_pos_pct: float
    speed_kmh: float
    current_stop_id: Optional[str]
    next_stop_id: Optional[str]
    at_stop: bool
    # Timestamp of the last stop arrival, populated only when at_stop is true.
    stop_ts: Optional[float] = None


@dataclass
class HeadwayResult:
    """Outcome of a headway computation for one bus."""

    route_id: str
    stop_id: Optional[str]
    bus_id: str
    lead_bus_id: Optional[str]
    ts: float
    scheduled_hw_sec: float
    actual_hw_sec: Optional[float]
    hw_ratio: Optional[float]
    gap_ahead_sec: Optional[float]
    next_ahead_bus_id: Optional[str]
    next_stop_id: Optional[str]
    bunched: bool

    def headway_payload(self) -> dict:
        """JSON-serialisable payload for HEADWAY_TOPIC (key = route_id)."""
        return {
            "route_id": self.route_id,
            "stop_id": self.stop_id,
            "bus_id": self.bus_id,
            "lead_bus_id": self.lead_bus_id,
            "ts": _iso_utc(self.ts),
            "scheduled_hw_sec": self.scheduled_hw_sec,
            "actual_hw_sec": self.actual_hw_sec,
            "hw_ratio": self.hw_ratio,
            "gap_ahead_sec": self.gap_ahead_sec,
            "bunched": self.bunched,
        }

    def should_alert(self) -> bool:
        """True when this observation warrants a bunching / large-gap alert."""
        if self.hw_ratio is not None and self.hw_ratio < BUNCHED_RATIO_THRESHOLD:
            return True
        if (
            self.gap_ahead_sec is not None
            and self.gap_ahead_sec > GAP_AHEAD_RATIO_THRESHOLD * self.scheduled_hw_sec
        ):
            return True
        return False

    def alert_payload(self, alert_id: str) -> dict:
        """JSON-serialisable payload for ALERTS_TOPIC (key = route_id)."""
        return {
            "alert_id": alert_id,
            "route_id": self.route_id,
            "ts": _iso_utc(self.ts),
            "trailing_bus_id": self.bus_id,
            "lead_bus_id": self.lead_bus_id,
            "stop_id": self.stop_id,
            "next_stop_id": self.next_stop_id,
            "actual_hw_sec": self.actual_hw_sec,
            "scheduled_hw_sec": self.scheduled_hw_sec,
            "hw_ratio": self.hw_ratio,
            "gap_ahead_sec": self.gap_ahead_sec,
        }


@dataclass
class RouteState:
    """In-memory state for a single route.

    ``positions`` maps bus_id -> PositionRecord (the most recent observation).
    ``stop_arrivals`` maps current_stop_id -> (bus_id, ts) recording which bus
    most recently arrived at that stop and when. State resets on restart.
    """

    route_id: str
    positions: Dict[str, PositionRecord] = field(default_factory=dict)
    stop_arrivals: Dict[str, Tuple[str, float]] = field(default_factory=dict)


class HeadwayTracker:
    """Stateful headway tracker across all routes.

    Keeps one :class:`RouteState` per ``route_id`` and enforces the per
    ``(route_id, bus_id)`` alert cooldown.
    """

    def __init__(
        self,
        scheduled_hw_sec: float,
        loop_length_m: float,
        bus_speed_mps: float,
        alert_cooldown_sec: float = 90.0,
    ) -> None:
        self.scheduled_hw_sec = scheduled_hw_sec
        self.loop_length_m = loop_length_m
        self.bus_speed_mps = bus_speed_mps
        self.alert_cooldown_sec = alert_cooldown_sec

        self.routes: Dict[str, RouteState] = {}
        # (route_id, bus_id) -> last alert emission timestamp.
        self._last_alert_ts: Dict[Tuple[str, str], float] = {}

    # -- distance helpers -------------------------------------------------

    def dist_m(self, route_pos_pct: float) -> float:
        """Convert a route position percentage into metres along the loop."""
        return (float(route_pos_pct) / 100.0) * self.loop_length_m

    def _forward_gap_m(self, behind_dist: float, ahead_dist: float) -> float:
        """Distance (metres) travelled forward from ``behind`` to ``ahead``."""
        return (ahead_dist - behind_dist) % self.loop_length_m

    # -- ingestion --------------------------------------------------------

    def observe(
        self,
        bus_id: str,
        route_id: str,
        ts: float,
        route_pos_pct: float,
        speed_kmh: float,
        current_stop_id: Optional[str],
        next_stop_id: Optional[str],
        at_stop: bool,
    ) -> HeadwayResult:
        """Ingest one position message and return the resulting headway.

        The order of operations matters: the stop-arrival table is updated
        *before* the headway is computed so that when the trailing bus is the
        one arriving, the table holds the *previous* bus that arrived at the
        stop (i.e. the lead bus), not itself.
        """
        state = self.routes.setdefault(route_id, RouteState(route_id=route_id))

        # Snapshot the previous arrival at this stop before mutating it.
        prev_arrival = (
            state.stop_arrivals.get(current_stop_id) if current_stop_id else None
        )

        # Record the last (bus_id, ts) seen at this stop when the bus is at it.
        if at_stop and current_stop_id is not None:
            state.stop_arrivals[current_stop_id] = (bus_id, ts)

        # Refresh this bus's latest position.
        prior = state.positions.get(bus_id)
        state.positions[bus_id] = PositionRecord(
            bus_id=bus_id,
            ts=ts,
            dist_m=self.dist_m(route_pos_pct),
            route_pos_pct=float(route_pos_pct),
            speed_kmh=float(speed_kmh),
            current_stop_id=current_stop_id,
            next_stop_id=next_stop_id,
            at_stop=at_stop,
            # Preserve a previously recorded stop arrival timestamp.
            stop_ts=(ts if at_stop else (prior.stop_ts if prior else None)),
        )

        return self._compute(
            state=state,
            bus_id=bus_id,
            route_id=route_id,
            ts=ts,
            current_stop_id=current_stop_id,
            next_stop_id=next_stop_id,
            at_stop=at_stop,
            prev_arrival=prev_arrival,
        )

    # -- computation ------------------------------------------------------

    def _compute(
        self,
        state: RouteState,
        bus_id: str,
        route_id: str,
        ts: float,
        current_stop_id: Optional[str],
        next_stop_id: Optional[str],
        at_stop: bool,
        prev_arrival: Optional[Tuple[str, float]],
    ) -> HeadwayResult:
        """Order buses by distance and compute headway + gap ahead."""
        bus_dist = state.positions[bus_id].dist_m

        # With fewer than two buses on the route we cannot compute a headway.
        if len(state.positions) < 2:
            return HeadwayResult(
                route_id=route_id,
                stop_id=current_stop_id,
                bus_id=bus_id,
                lead_bus_id=None,
                ts=ts,
                scheduled_hw_sec=self.scheduled_hw_sec,
                actual_hw_sec=None,
                hw_ratio=None,
                gap_ahead_sec=None,
                next_ahead_bus_id=None,
                next_stop_id=next_stop_id,
                bunched=False,
            )

        # Forward gap from this bus to every other bus, sorted ascending.
        others = [
            (other_bus_id, self._forward_gap_m(bus_dist, rec.dist_m))
            for other_bus_id, rec in state.positions.items()
            if other_bus_id != bus_id
        ]
        others.sort(key=lambda item: item[1])

        lead_bus_id, lead_gap_m = others[0]
        next_ahead_bus_id = others[1][0] if len(others) > 1 else None
        lead_dist = state.positions[lead_bus_id].dist_m

        # ------------------------------------------------------------------
        # actual_hw_sec: the time gap (seconds) between *this* bus and the
        # bus immediately ahead of it (lead_bus_id).
        #
        #   - When this bus is at a stop (at_stop) and the last bus recorded
        #     arriving at that same stop is a *different* bus, we use the real
        #     observed stop-arrival delta: ts - previous_arrival_ts. This is
        #     the most accurate headway because it is measured at a fixed
        #     physical point on the route.
        #   - Otherwise we fall back to the distance-based estimate: the
        #     forward distance to the lead bus divided by the average bus
        #     speed, i.e. ((lead_dist - bus_dist) % LOOP_LENGTH_M) / speed.
        # ------------------------------------------------------------------
        actual_hw_sec: Optional[float] = None
        if at_stop and prev_arrival is not None and prev_arrival[0] != bus_id:
            actual_hw_sec = ts - prev_arrival[1]
        else:
            actual_hw_sec = lead_gap_m / self.bus_speed_mps

        hw_ratio = round(actual_hw_sec / self.scheduled_hw_sec, 2)

        # ------------------------------------------------------------------
        # gap_ahead_sec: the time gap (seconds) *ahead of the lead bus*, i.e.
        # between lead_bus_id and next_ahead_bus_id (the bus ahead of the
        # lead). It measures how much room the lead bus has before the bus in
        # front of it, which reveals a widening gap (service hole) behind it.
        #
        #   ((next_ahead_dist - lead_dist) % LOOP_LENGTH_M) / BUS_SPEED_MPS
        #
        # It is None when there is no third bus to measure against.
        # ------------------------------------------------------------------
        gap_ahead_sec: Optional[float] = None
        if next_ahead_bus_id is not None:
            next_ahead_dist = state.positions[next_ahead_bus_id].dist_m
            gap_ahead_sec = (
                self._forward_gap_m(lead_dist, next_ahead_dist) / self.bus_speed_mps
            )

        return HeadwayResult(
            route_id=route_id,
            stop_id=current_stop_id,
            bus_id=bus_id,
            lead_bus_id=lead_bus_id,
            ts=ts,
            scheduled_hw_sec=self.scheduled_hw_sec,
            actual_hw_sec=actual_hw_sec,
            hw_ratio=hw_ratio,
            gap_ahead_sec=gap_ahead_sec,
            next_ahead_bus_id=next_ahead_bus_id,
            next_stop_id=next_stop_id,
            bunched=hw_ratio < BUNCHED_RATIO_THRESHOLD,
        )

    # -- alert cooldown ---------------------------------------------------

    def cooldown_allows(self, route_id: str, bus_id: str, ts: float) -> bool:
        """Return True when an alert for (route_id, bus_id) may be emitted.

        Enforces ``alert_cooldown_sec`` between successive alerts for the same
        pair. On the first alert the timestamp is recorded; subsequent calls
        within the cooldown window return False and do not reset the timer.
        """
        key = (route_id, bus_id)
        last = self._last_alert_ts.get(key)
        if last is not None and (ts - last) < self.alert_cooldown_sec:
            return False
        self._last_alert_ts[key] = ts
        return True
