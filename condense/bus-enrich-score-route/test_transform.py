"""Unit tests for the ``bus-enrich-score-route`` transform.

Run with:  pytest test_transform.py -v

No Kafka broker is required: the pure logic lives in ``transform.py`` and the
Kafka routing in ``main.py`` is exercised with lightweight fakes.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from main import BusEnrichScoreRouteApp
from transform import (
    Config,
    ConfigError,
    TransformState,
    compute_eta_sec,
    compute_next_stop,
    osuna_newell_avg_wait,
    osuna_newell_wait_reduction_pct,
)


# --------------------------------------------------------------------------- #
# Fixtures / helpers
# --------------------------------------------------------------------------- #
@pytest.fixture
def config() -> Config:
    """Config built from the minimum required env vars (rest use defaults)."""
    return Config.from_env(
        {
            "KAFKA_BROKER_URL": "broker:9092",
            "KAFKA_SASL_USERNAME": "svc-user",
            "KAFKA_SASL_PASSWORD": "svc-pass",
        }
    )


class FakeClock:
    """Deterministic monotonic clock for throttle assertions."""

    def __init__(self, start: float = 0.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def state(config: Config, clock: FakeClock) -> TransformState:
    return TransformState(config, clock=clock)


class FakeProducer:
    def __init__(self) -> None:
        self.sent: list[tuple[str, bytes, dict]] = []

    async def send_and_wait(self, topic: str, key: bytes, value: bytes) -> None:
        self.sent.append((topic, key, json.loads(value.decode("utf-8"))))


class FakeMessage:
    def __init__(self, topic: str, payload: dict, offset: int = 0) -> None:
        self.topic = topic
        self.offset = offset
        self.value = json.dumps(payload).encode("utf-8")


# --------------------------------------------------------------------------- #
# Config
# --------------------------------------------------------------------------- #
def test_config_defaults_and_required(config: Config) -> None:
    assert config.security_protocol == "SASL_PLAINTEXT"
    assert config.sasl_mechanism == "SCRAM-SHA-512"
    assert config.consumer_group == "zuban-kesari_app3_enrich"
    assert config.eta_topic == "zuban-kesari_eta_display"
    assert config.loop_length_m == 8000.0
    assert config.emit_interval_sec == 2.0
    assert config.input_topics == (
        "zuban-kesari_bunching_alerts",
        "zuban-kesari_headway",
        "zuban-kesari_positions_clean",
        "zuban-kesari_load_raw",
        "zuban-kesari_traffic_events",
    )


def test_config_missing_required_raises() -> None:
    with pytest.raises(ConfigError):
        Config.from_env({"KAFKA_SASL_USERNAME": "u", "KAFKA_SASL_PASSWORD": "p"})


def test_config_non_numeric_raises() -> None:
    with pytest.raises(ConfigError):
        Config.from_env(
            {
                "KAFKA_BROKER_URL": "b:9092",
                "KAFKA_SASL_USERNAME": "u",
                "KAFKA_SASL_PASSWORD": "p",
                "LOOP_LENGTH_M": "not-a-number",
            }
        )


# --------------------------------------------------------------------------- #
# Osuna-Newell wait model
# --------------------------------------------------------------------------- #
def test_osuna_newell_avg_wait_formula() -> None:
    # (600/2) * (1 + 0.5^2) = 300 * 1.25 = 375
    assert osuna_newell_avg_wait(600.0, 0.5) == pytest.approx(375.0)


def test_osuna_newell_avg_wait_zero_headway() -> None:
    assert osuna_newell_avg_wait(0.0, 0.5) == 0.0


def test_osuna_newell_wait_reduction_regular_service_is_zero() -> None:
    # cv == 0 -> before == after -> no reduction
    assert osuna_newell_wait_reduction_pct(600.0, 0.0) == 0


def test_osuna_newell_wait_reduction_bunched() -> None:
    # before = 375, after = 300 -> (1 - 300/375) * 100 = 20
    assert osuna_newell_wait_reduction_pct(600.0, 0.5) == 20


def test_osuna_newell_wait_reduction_zero_headway_is_zero() -> None:
    assert osuna_newell_wait_reduction_pct(0.0, 0.9) == 0


# --------------------------------------------------------------------------- #
# Geometry
# --------------------------------------------------------------------------- #
def test_compute_next_stop_at_loop_start() -> None:
    stop_id, dist = compute_next_stop("R1", 0.0, 8000.0)
    assert stop_id == "R1-S1"
    assert dist == pytest.approx(1000.0)


def test_compute_next_stop_mid_segment() -> None:
    stop_id, dist = compute_next_stop("R1", 12.5, 8000.0)
    assert stop_id == "R1-S2"
    assert dist == pytest.approx(1000.0)


def test_compute_next_stop_wraps_at_100_pct() -> None:
    stop_id, dist = compute_next_stop("R1", 100.0, 8000.0)
    assert stop_id == "R1-S1"
    assert dist == pytest.approx(1000.0)


def test_compute_eta_sec_uses_speed() -> None:
    # 1000 m at 36 km/h (10 m/s) -> 100 s
    assert compute_eta_sec(1000.0, 36.0, 6.667, 1.0) == 100


def test_compute_eta_sec_floors_speed() -> None:
    # 0 km/h falls back to MIN_SPEED_MPS -> 1000 / 1.0 = 1000 s
    assert compute_eta_sec(1000.0, 0.0, 6.667, 1.0) == 1000


def test_compute_eta_sec_uses_fallback_when_speed_missing() -> None:
    # 1000 m at 6.667 m/s -> 150 s
    assert compute_eta_sec(1000.0, None, 6.667, 1.0) == 150


# --------------------------------------------------------------------------- #
# LOAD_TOPIC
# --------------------------------------------------------------------------- #
def test_load_pct_is_cached_when_present(state: TransformState) -> None:
    state.handle_load({"bus_id": "B1", "load_pct": 42.5})
    assert state.load_by_bus["B1"] == 42.5


def test_load_pct_derived_from_passengers_and_capacity(state: TransformState) -> None:
    state.handle_load({"bus_id": "B1", "passengers": 30, "capacity": 40})
    assert state.load_by_bus["B1"] == 75.0


def test_load_pct_derived_with_zero_capacity_uses_one(state: TransformState) -> None:
    state.handle_load({"bus_id": "B1", "passengers": 5, "capacity": 0})
    assert state.load_by_bus["B1"] == 500.0


def test_load_missing_bus_id_is_ignored(state: TransformState) -> None:
    state.handle_load({"passengers": 10, "capacity": 40})
    assert state.load_by_bus == {}


def test_load_missing_passengers_is_ignored(state: TransformState) -> None:
    state.handle_load({"bus_id": "B1", "capacity": 40})
    assert state.load_by_bus == {}


# --------------------------------------------------------------------------- #
# TRAFFIC_TOPIC
# --------------------------------------------------------------------------- #
def test_traffic_delay_sec_cached(state: TransformState) -> None:
    state.handle_traffic({"route_id": "R1", "active": True, "delay_sec": 120})
    assert state.traffic_delay_by_route["R1"] == 120.0


def test_traffic_delay_factor_converted_to_seconds(state: TransformState) -> None:
    # factor 1.5 -> (1.5 - 1.0) * 300 = 150 s
    state.handle_traffic({"route_id": "R1", "active": True, "delay_factor": 1.5})
    assert state.traffic_delay_by_route["R1"] == 150.0


def test_traffic_inactive_message_is_ignored(state: TransformState) -> None:
    state.handle_traffic({"route_id": "R1", "active": True, "delay_sec": 90})
    state.handle_traffic({"route_id": "R1", "active": False, "delay_sec": 999})
    assert state.traffic_delay_by_route["R1"] == 90.0


def test_traffic_missing_route_id_is_ignored(state: TransformState) -> None:
    state.handle_traffic({"active": True, "delay_sec": 60})
    assert state.traffic_delay_by_route == {}


def test_traffic_missing_delay_fields_is_ignored(state: TransformState) -> None:
    state.handle_traffic({"route_id": "R1", "active": True})
    assert state.traffic_delay_by_route == {}


# --------------------------------------------------------------------------- #
# POSITIONS_TOPIC
# --------------------------------------------------------------------------- #
def test_positions_emits_eta_record(state: TransformState) -> None:
    state.handle_load({"bus_id": "B1", "load_pct": 55.0})
    record = state.handle_positions(
        {"route_id": "R1", "bus_id": "B1", "route_pos_pct": 12.5, "speed_kmh": 36.0, "ts": 1000}
    )
    assert record is not None
    assert record["route_id"] == "R1"
    assert record["stop_id"] == "R1-S2"
    assert record["bus_id"] == "B1"
    assert record["eta_sec"] == 100
    assert record["load_pct"] == 55.0
    assert record["bunched"] is False
    assert record["ts"] == 1000
    assert state.active_buses_by_route["R1"] == {"B1"}


def test_positions_emit_is_throttled_per_route(state: TransformState, clock: FakeClock) -> None:
    first = state.handle_positions({"route_id": "R1", "bus_id": "B1", "route_pos_pct": 10.0})
    second = state.handle_positions({"route_id": "R1", "bus_id": "B2", "route_pos_pct": 20.0})
    assert first is not None
    assert second is None  # within EMIT_INTERVAL_SEC
    clock.advance(2.0)
    third = state.handle_positions({"route_id": "R1", "bus_id": "B2", "route_pos_pct": 20.0})
    assert third is not None


def test_positions_missing_route_id_returns_none(state: TransformState) -> None:
    assert state.handle_positions({"bus_id": "B1", "route_pos_pct": 10.0}) is None


def test_positions_missing_bus_id_returns_none(state: TransformState) -> None:
    assert state.handle_positions({"route_id": "R1", "route_pos_pct": 10.0}) is None


def test_positions_missing_route_pos_pct_returns_none(state: TransformState) -> None:
    assert state.handle_positions({"route_id": "R1", "bus_id": "B1"}) is None


# --------------------------------------------------------------------------- #
# HEADWAY_TOPIC
# --------------------------------------------------------------------------- #
def test_headway_metrics_emitted(state: TransformState, clock: FakeClock) -> None:
    state.handle_positions({"route_id": "R1", "bus_id": "B1", "route_pos_pct": 5.0})
    state.handle_positions({"route_id": "R1", "bus_id": "B2", "route_pos_pct": 55.0})
    state.handle_headway({"route_id": "R1", "bus_id": "B1", "actual_hw_sec": 300, "bunched": True})
    # The first headway update consumes the per-route throttle window; advance
    # past EMIT_INTERVAL_SEC so the non-bunched update is eligible to emit.
    clock.advance(2.0)
    record = state.handle_headway(
        {"route_id": "R1", "bus_id": "B2", "actual_hw_sec": 900, "bunched": False, "ts": 7}
    )
    assert record is not None
    assert record["route_id"] == "R1"
    assert record["active_buses"] == 2
    assert record["avg_headway_sec"] == 600.0
    assert record["headway_cv"] == 0.5
    assert record["bunched_pairs"] == 1
    assert record["avg_wait_sec"] == 375
    assert record["ts"] == 7


def test_headway_emit_is_throttled_per_route(state: TransformState, clock: FakeClock) -> None:
    first = state.handle_headway({"route_id": "R1", "bus_id": "B1", "actual_hw_sec": 300})
    second = state.handle_headway({"route_id": "R1", "bus_id": "B2", "actual_hw_sec": 300})
    assert first is not None
    assert second is None
    clock.advance(2.0)
    assert state.handle_headway({"route_id": "R1", "bus_id": "B2", "actual_hw_sec": 300}) is not None


def test_headway_missing_bus_id_returns_none(state: TransformState) -> None:
    assert state.handle_headway({"route_id": "R1", "actual_hw_sec": 300}) is None


def test_headway_missing_actual_hw_is_tolerated(state: TransformState) -> None:
    record = state.handle_headway({"route_id": "R1", "bus_id": "B1"})
    assert record is not None
    assert record["avg_headway_sec"] == 0.0
    assert record["avg_wait_sec"] == 0


# --------------------------------------------------------------------------- #
# ALERTS_TOPIC — skip guard
# --------------------------------------------------------------------------- #
def test_skip_guard_drops_already_enriched(state: TransformState) -> None:
    assert state.handle_alerts({"route_id": "R1", "alert_id": "A1", "enriched": True}) is None


def test_skip_guard_drops_message_with_severity_score(state: TransformState) -> None:
    assert state.handle_alerts({"route_id": "R1", "alert_id": "A1", "severity_score": 80}) is None


def test_skip_guard_allows_plain_alert(state: TransformState) -> None:
    record = state.handle_alerts({"route_id": "R1", "alert_id": "A1"})
    assert record is not None
    assert record["enriched"] is True


def test_alert_missing_route_id_returns_none(state: TransformState) -> None:
    assert state.handle_alerts({"alert_id": "A1"}) is None


# --------------------------------------------------------------------------- #
# ALERTS_TOPIC — enrichment
# --------------------------------------------------------------------------- #
def test_alert_enrichment_joins_load_traffic_and_scores(state: TransformState) -> None:
    state.handle_load({"bus_id": "LEAD", "load_pct": 100.0})
    state.handle_load({"bus_id": "TRAIL", "load_pct": 100.0})
    state.handle_traffic({"route_id": "R1", "active": True, "delay_sec": 300})
    state.handle_positions({"route_id": "R1", "bus_id": "TRAIL", "route_pos_pct": 12.5})
    state.handle_headway({"route_id": "R1", "bus_id": "LEAD", "actual_hw_sec": 300, "bunched": True})
    state.handle_headway({"route_id": "R1", "bus_id": "TRAIL", "actual_hw_sec": 900, "bunched": False})

    record = state.handle_alerts(
        {
            "alert_id": "A1",
            "route_id": "R1",
            "lead_bus_id": "LEAD",
            "trailing_bus_id": "TRAIL",
            "scheduled_hw_sec": 600,
            "actual_hw_sec": 200,
        }
    )
    assert record is not None
    assert record["alert_id"] == "A1"
    assert record["lead_load_pct"] == 100.0
    assert record["trailing_load_pct"] == 100.0
    assert record["traffic_delay_sec"] == 300.0
    # 40*0.667 + 30*1.0 + 30*1.0 = 86.67 -> 87
    assert record["severity_score"] == 87
    assert record["severity"] == "CRITICAL"
    # hold = clamp(0.5 * (600 - 200)) = 200
    assert record["hold_sec"] == 200
    # before = 375, after = 300 -> 20 %
    assert record["est_wait_reduction_pct"] == 20
    assert record["recommended_action"] == "Hold bus TRAIL for 3.3 min at next stop R1-S2"
    assert record["enriched"] is True


def test_alert_hold_sec_clamped_to_bounds(state: TransformState) -> None:
    low = state.handle_alerts(
        {"route_id": "R1", "alert_id": "A1", "scheduled_hw_sec": 600, "actual_hw_sec": 590}
    )
    high = state.handle_alerts(
        {"route_id": "R1", "alert_id": "A2", "scheduled_hw_sec": 600, "actual_hw_sec": 0}
    )
    assert low["hold_sec"] == 60
    assert high["hold_sec"] == 240


def test_alert_missing_fields_still_enriches(state: TransformState) -> None:
    """Missing-field message: no headway, no load, no traffic -> safe defaults."""
    record = state.handle_alerts({"route_id": "R1", "alert_id": "A1"})
    assert record is not None
    assert record["severity_score"] == 0
    assert record["severity"] == "WARN"
    assert record["hold_sec"] == 0
    assert record["est_wait_reduction_pct"] == 0
    assert record["lead_load_pct"] is None
    assert record["trailing_load_pct"] is None
    assert record["traffic_delay_sec"] == 0.0
    assert record["recommended_action"] == "Hold bus None for 0.0 min at next stop None"


def test_alert_severity_thresholds(state: TransformState) -> None:
    # score 3 -> WARN
    warn = state.handle_alerts(
        {"route_id": "R1", "alert_id": "A1", "scheduled_hw_sec": 600, "actual_hw_sec": 550}
    )
    # score 20 -> WARN (below the HIGH threshold of 50)
    low = state.handle_alerts(
        {"route_id": "R1", "alert_id": "A2", "scheduled_hw_sec": 600, "actual_hw_sec": 300}
    )
    # score 50 -> HIGH (headway deficit 20 + full load 30)
    state.handle_load({"bus_id": "LEAD", "load_pct": 100.0})
    high = state.handle_alerts(
        {
            "route_id": "R1",
            "alert_id": "A3",
            "lead_bus_id": "LEAD",
            "scheduled_hw_sec": 600,
            "actual_hw_sec": 300,
        }
    )
    assert warn["severity"] == "WARN"
    assert low["severity"] == "WARN"
    assert high["severity"] == "HIGH"


# --------------------------------------------------------------------------- #
# Kafka routing (main.py) — never produce back to ALERTS_TOPIC
# --------------------------------------------------------------------------- #
def _run(coro):
    return asyncio.run(coro)


def test_routing_alert_goes_to_enriched_topic_only(config: Config) -> None:
    app = BusEnrichScoreRouteApp(config)
    producer = FakeProducer()
    app._producer = producer

    _run(app._process(FakeMessage(config.alerts_topic, {"route_id": "R1", "alert_id": "A1"})))

    assert len(producer.sent) == 1
    topic, key, payload = producer.sent[0]
    assert topic == config.enriched_alerts_topic
    assert topic != config.alerts_topic
    assert key == b"R1"
    assert payload["enriched"] is True


def test_routing_skipped_alert_produces_nothing(config: Config) -> None:
    app = BusEnrichScoreRouteApp(config)
    producer = FakeProducer()
    app._producer = producer

    _run(app._process(FakeMessage(config.alerts_topic, {"route_id": "R1", "enriched": True})))

    assert producer.sent == []


def test_routing_positions_goes_to_eta_topic(config: Config) -> None:
    app = BusEnrichScoreRouteApp(config)
    producer = FakeProducer()
    app._producer = producer

    _run(
        app._process(
            FakeMessage(
                config.positions_topic,
                {"route_id": "R1", "bus_id": "B1", "route_pos_pct": 0.0, "speed_kmh": 36.0},
            )
        )
    )

    assert len(producer.sent) == 1
    assert producer.sent[0][0] == config.eta_topic


def test_routing_headway_goes_to_metrics_topic(config: Config) -> None:
    app = BusEnrichScoreRouteApp(config)
    producer = FakeProducer()
    app._producer = producer

    _run(app._process(FakeMessage(config.headway_topic, {"route_id": "R1", "bus_id": "B1", "actual_hw_sec": 300})))

    assert len(producer.sent) == 1
    assert producer.sent[0][0] == config.metrics_topic


def test_routing_load_and_traffic_produce_nothing(config: Config) -> None:
    app = BusEnrichScoreRouteApp(config)
    producer = FakeProducer()
    app._producer = producer

    _run(app._process(FakeMessage(config.load_topic, {"bus_id": "B1", "load_pct": 10})))
    _run(app._process(FakeMessage(config.traffic_topic, {"route_id": "R1", "active": True, "delay_sec": 30})))

    assert producer.sent == []
    assert app.state.load_by_bus["B1"] == 10.0
    assert app.state.traffic_delay_by_route["R1"] == 30.0


def test_routing_drops_non_json_message(config: Config) -> None:
    app = BusEnrichScoreRouteApp(config)
    producer = FakeProducer()
    app._producer = producer

    msg = FakeMessage(config.load_topic, {})
    msg.value = b"not-json{"
    _run(app._process(msg))

    assert producer.sent == []
