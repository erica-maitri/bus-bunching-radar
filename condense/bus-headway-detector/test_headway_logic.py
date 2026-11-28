"""Unit tests for the bus headway / bunching detector.

All Kafka I/O is mocked — these tests exercise the pure domain logic in
``headway_logic.py`` plus the pure helpers in ``app.py`` (message parsing).

Run with:  pytest test_headway_logic.py -v
"""

from __future__ import annotations

import json
from typing import Any, Dict

import pytest

from headway_logic import (
    BUNCHED_RATIO_THRESHOLD,
    HeadwayTracker,
    RouteState,
    _iso_utc,
)
from app import parse_position, parse_ts, Settings, ConfigError


# ---------------------------------------------------------------------------
# Fixtures / helpers
# ---------------------------------------------------------------------------
LOOP = 8000.0
SPEED = 6.667
SCHED = 300.0


def make_tracker(cooldown: float = 90.0) -> HeadwayTracker:
    return HeadwayTracker(
        scheduled_hw_sec=SCHED,
        loop_length_m=LOOP,
        bus_speed_mps=SPEED,
        alert_cooldown_sec=cooldown,
    )


def observe(
    tracker: HeadwayTracker,
    bus_id: str,
    ts: float,
    pct: float,
    *,
    route_id: str = "R1",
    at_stop: bool = False,
    current_stop_id: str | None = "S1",
    next_stop_id: str | None = "S2",
    speed_kmh: float = 24.0,
):
    return tracker.observe(
        bus_id=bus_id,
        route_id=route_id,
        ts=ts,
        route_pos_pct=pct,
        speed_kmh=speed_kmh,
        current_stop_id=current_stop_id,
        next_stop_id=next_stop_id,
        at_stop=at_stop,
    )


# ---------------------------------------------------------------------------
# dist_m / distance helpers
# ---------------------------------------------------------------------------
def test_dist_m_converts_percentage_to_metres():
    """100% of the loop equals the full loop length in metres."""
    tracker = make_tracker()
    assert tracker.dist_m(0.0) == 0.0
    assert tracker.dist_m(100.0) == pytest.approx(LOOP)
    assert tracker.dist_m(50.0) == pytest.approx(LOOP / 2)


def test_forward_gap_wraps_around_loop():
    """Gap from a bus near the end to one near the start wraps forward."""
    tracker = make_tracker()
    assert tracker._forward_gap_m(7500.0, 500.0) == pytest.approx(1000.0)


# ---------------------------------------------------------------------------
# Single-bus route
# ---------------------------------------------------------------------------
def test_single_bus_has_no_headway():
    """A route with only one bus cannot produce a headway."""
    tracker = make_tracker()
    result = observe(tracker, "B1", ts=1000.0, pct=10.0)

    assert result.lead_bus_id is None
    assert result.actual_hw_sec is None
    assert result.hw_ratio is None
    assert result.gap_ahead_sec is None
    assert result.bunched is False
    assert result.should_alert() is False


def test_two_buses_produce_distance_based_headway():
    """With two buses, headway is forward-distance / bus speed."""
    tracker = make_tracker()
    observe(tracker, "LEAD", ts=1000.0, pct=20.0)  # 1600 m
    result = observe(tracker, "TRAIL", ts=1001.0, pct=10.0)  # 800 m

    expected_gap_m = 1600.0 - 800.0
    assert result.lead_bus_id == "LEAD"
    assert result.actual_hw_sec == pytest.approx(expected_gap_m / SPEED)
    assert result.hw_ratio == round((expected_gap_m / SPEED) / SCHED, 2)
    assert result.gap_ahead_sec is None  # no third bus


def test_lead_bus_selection_ignores_buses_behind():
    """The lead is the nearest bus *ahead*, not just any other bus."""
    tracker = make_tracker()
    observe(tracker, "BEHIND", ts=1000.0, pct=5.0)  # 400 m
    observe(tracker, "AHEAD", ts=1000.0, pct=30.0)  # 2400 m
    result = observe(tracker, "SELF", ts=1000.0, pct=10.0)  # 800 m

    assert result.lead_bus_id == "AHEAD"


# ---------------------------------------------------------------------------
# Stop-arrival delta branch
# ---------------------------------------------------------------------------
def test_stop_arrival_delta_used_when_at_stop_and_different_lead():
    """At a stop, headway uses the real stop-arrival timestamp delta."""
    tracker = make_tracker()
    # Lead bus arrives at S1 at t=1000.
    observe(tracker, "LEAD", ts=1000.0, pct=20.0, at_stop=True, current_stop_id="S1")
    # Trailing bus arrives at the same stop 60s later.
    result = observe(
        tracker, "TRAIL", ts=1060.0, pct=20.0, at_stop=True, current_stop_id="S1"
    )

    assert result.lead_bus_id == "LEAD"
    assert result.actual_hw_sec == pytest.approx(60.0)
    assert result.hw_ratio == round(60.0 / SCHED, 2)


def test_same_bus_at_stop_does_not_produce_zero_delta():
    """A bus arriving at its own previously-recorded stop must not self-match."""
    tracker = make_tracker()
    observe(tracker, "B1", ts=1000.0, pct=20.0, at_stop=True, current_stop_id="S1")
    observe(tracker, "B2", ts=1000.0, pct=50.0, at_stop=False, current_stop_id="S3")
    # B1 arrives at S1 again; prev_arrival is (B1, 1000) -> must fall back.
    result = observe(tracker, "B1", ts=1300.0, pct=20.0, at_stop=True, current_stop_id="S1")

    # Distance-based fallback, not the 300s self delta.
    assert result.actual_hw_sec != pytest.approx(300.0)


def test_at_stop_without_prior_arrival_falls_back_to_distance():
    """First arrival at a stop has no prior record, so use distance."""
    tracker = make_tracker()
    observe(tracker, "LEAD", ts=1000.0, pct=20.0, at_stop=False, current_stop_id=None)
    result = observe(
        tracker, "TRAIL", ts=1060.0, pct=10.0, at_stop=True, current_stop_id="S1"
    )

    expected = (1600.0 - 800.0) / SPEED
    assert result.actual_hw_sec == pytest.approx(expected)


def test_stop_arrival_state_keyed_per_stop():
    """Arrivals at different stops are tracked independently."""
    tracker = make_tracker()
    observe(tracker, "LEAD", ts=1000.0, pct=20.0, at_stop=True, current_stop_id="S1")
    observe(tracker, "LEAD", ts=1100.0, pct=40.0, at_stop=True, current_stop_id="S2")

    state = tracker.routes["R1"]
    assert state.stop_arrivals["S1"] == ("LEAD", 1000.0)
    assert state.stop_arrivals["S2"] == ("LEAD", 1100.0)


# ---------------------------------------------------------------------------
# gap_ahead_sec
# ---------------------------------------------------------------------------
def test_gap_ahead_computed_with_three_buses():
    """gap_ahead is the time gap between the lead bus and the next one ahead."""
    tracker = make_tracker()
    observe(tracker, "FRONT", ts=1000.0, pct=30.0)  # 2400 m
    observe(tracker, "LEAD", ts=1000.0, pct=20.0)  # 1600 m
    result = observe(tracker, "TRAIL", ts=1000.0, pct=10.0)  # 800 m

    assert result.lead_bus_id == "LEAD"
    assert result.next_ahead_bus_id == "FRONT"
    assert result.gap_ahead_sec == pytest.approx((2400.0 - 1600.0) / SPEED)


def test_gap_ahead_wraps_around_loop():
    """gap_ahead uses modulo arithmetic across the loop boundary."""
    tracker = make_tracker()
    observe(tracker, "FRONT", ts=1000.0, pct=2.0)  # 160 m
    observe(tracker, "LEAD", ts=1000.0, pct=95.0)  # 7600 m
    result = observe(tracker, "TRAIL", ts=1000.0, pct=90.0)  # 7200 m

    expected = (160.0 - 7600.0) % LOOP / SPEED
    assert result.gap_ahead_sec == pytest.approx(expected)


# ---------------------------------------------------------------------------
# hw_ratio / bunched
# ---------------------------------------------------------------------------
def test_hw_ratio_is_rounded_to_two_decimals():
    tracker = make_tracker()
    observe(tracker, "LEAD", ts=1000.0, pct=20.0)
    result = observe(tracker, "TRAIL", ts=1000.0, pct=10.0)

    assert result.hw_ratio == round(result.actual_hw_sec / SCHED, 2)


def test_bunched_true_when_ratio_below_threshold():
    """Very close buses (small headway) are flagged as bunched."""
    tracker = make_tracker()
    observe(tracker, "LEAD", ts=1000.0, pct=10.5)  # 840 m
    result = observe(tracker, "TRAIL", ts=1000.0, pct=10.0)  # 800 m

    assert result.hw_ratio < BUNCHED_RATIO_THRESHOLD
    assert result.bunched is True


def test_bunched_false_when_ratio_at_or_above_threshold():
    """A headway at exactly the threshold is not bunched (strict <)."""
    tracker = make_tracker()
    # ratio exactly 0.40 -> headway = 120s -> 800.0 m at 6.667 m/s
    gap_m = 0.40 * SCHED * SPEED
    lead_pct = (800.0 + gap_m) / LOOP * 100.0
    observe(tracker, "LEAD", ts=1000.0, pct=lead_pct)
    result = observe(tracker, "TRAIL", ts=1000.0, pct=10.0)

    assert result.hw_ratio == pytest.approx(0.40, abs=0.01)
    assert result.bunched is False


def test_headway_payload_shape():
    """The headway payload carries exactly the contracted fields."""
    tracker = make_tracker()
    observe(tracker, "LEAD", ts=1000.0, pct=20.0)
    result = observe(tracker, "TRAIL", ts=1000.0, pct=10.0, current_stop_id="S7")

    payload = result.headway_payload()
    assert set(payload.keys()) == {
        "route_id",
        "stop_id",
        "bus_id",
        "lead_bus_id",
        "ts",
        "scheduled_hw_sec",
        "actual_hw_sec",
        "hw_ratio",
        "gap_ahead_sec",
        "bunched",
    }
    assert payload["stop_id"] == "S7"
    assert payload["scheduled_hw_sec"] == SCHED


# ---------------------------------------------------------------------------
# Alerting
# ---------------------------------------------------------------------------
def test_alert_on_bunching():
    tracker = make_tracker()
    observe(tracker, "LEAD", ts=1000.0, pct=10.5)
    result = observe(tracker, "TRAIL", ts=1000.0, pct=10.0)

    assert result.should_alert() is True
    alert = result.alert_payload("abc")
    assert alert["alert_id"] == "abc"
    assert alert["trailing_bus_id"] == "TRAIL"
    assert alert["lead_bus_id"] == "LEAD"
    assert alert["scheduled_hw_sec"] == SCHED


def test_alert_on_large_gap_ahead():
    """A gap ahead > 1.6x scheduled headway alerts even if hw_ratio is normal."""
    tracker = make_tracker()
    observe(tracker, "FRONT", ts=1000.0, pct=90.0)  # 7200 m
    observe(tracker, "LEAD", ts=1000.0, pct=20.0)  # 1600 m
    result = observe(tracker, "TRAIL", ts=1000.0, pct=10.0)  # 800 m

    assert result.gap_ahead_sec > 1.6 * SCHED
    assert result.should_alert() is True


def test_no_alert_when_headway_and_gap_are_healthy():
    """Normal spacing produces no alert."""
    tracker = make_tracker()
    observe(tracker, "FRONT", ts=1000.0, pct=45.0)
    observe(tracker, "LEAD", ts=1000.0, pct=30.0)
    result = observe(tracker, "TRAIL", ts=1000.0, pct=15.0)

    assert result.should_alert() is False


def test_alert_payload_shape():
    tracker = make_tracker()
    observe(tracker, "LEAD", ts=1000.0, pct=10.5)
    result = observe(tracker, "TRAIL", ts=1000.0, pct=10.0, current_stop_id="S9")

    alert = result.alert_payload("id-1")
    assert set(alert.keys()) == {
        "alert_id",
        "route_id",
        "ts",
        "trailing_bus_id",
        "lead_bus_id",
        "stop_id",
        "next_stop_id",
        "actual_hw_sec",
        "scheduled_hw_sec",
        "hw_ratio",
        "gap_ahead_sec",
    }
    assert alert["stop_id"] == "S9"


# ---------------------------------------------------------------------------
# Alert cooldown
# ---------------------------------------------------------------------------
def test_cooldown_allows_first_alert():
    tracker = make_tracker(cooldown=90.0)
    assert tracker.cooldown_allows("R1", "B1", 1000.0) is True


def test_cooldown_suppresses_alert_within_window():
    tracker = make_tracker(cooldown=90.0)
    tracker.cooldown_allows("R1", "B1", 1000.0)
    assert tracker.cooldown_allows("R1", "B1", 1089.0) is False


def test_cooldown_allows_alert_after_window():
    tracker = make_tracker(cooldown=90.0)
    tracker.cooldown_allows("R1", "B1", 1000.0)
    assert tracker.cooldown_allows("R1", "B1", 1090.0) is True


def test_cooldown_is_per_route_and_bus():
    tracker = make_tracker(cooldown=90.0)
    tracker.cooldown_allows("R1", "B1", 1000.0)
    # Different bus on same route is independent.
    assert tracker.cooldown_allows("R1", "B2", 1000.0) is True
    # Different route for same bus is independent.
    assert tracker.cooldown_allows("R2", "B1", 1000.0) is True


def test_cooldown_does_not_reset_on_suppressed_alert():
    """A suppressed alert must not extend the cooldown window."""
    tracker = make_tracker(cooldown=90.0)
    tracker.cooldown_allows("R1", "B1", 1000.0)
    assert tracker.cooldown_allows("R1", "B1", 1080.0) is False
    # Still suppressed relative to the original 1000s emission.
    assert tracker.cooldown_allows("R1", "B1", 1089.0) is False
    assert tracker.cooldown_allows("R1", "B1", 1090.0) is True


# ---------------------------------------------------------------------------
# Multi-route isolation
# ---------------------------------------------------------------------------
def test_routes_are_isolated():
    """Buses on different routes never influence each other's headway."""
    tracker = make_tracker()
    observe(tracker, "B1", ts=1000.0, pct=10.0, route_id="R1")
    result = observe(tracker, "B2", ts=1000.0, pct=80.0, route_id="R2")

    assert result.lead_bus_id is None
    assert set(tracker.routes.keys()) == {"R1", "R2"}
    assert len(tracker.routes["R1"].positions) == 1
    assert len(tracker.routes["R2"].positions) == 1


# ---------------------------------------------------------------------------
# parse_position (app.py)
# ---------------------------------------------------------------------------
def test_parse_position_valid_message():
    raw = json.dumps(
        {
            "bus_id": "B1",
            "route_id": "R1",
            "ts": 1000.0,
            "route_pos_pct": 10.0,
        }
    ).encode()
    parsed = parse_position(raw)
    assert parsed is not None
    assert parsed["bus_id"] == "B1"


def test_parse_position_invalid_json_returns_none():
    assert parse_position(b"not-json") is None


def test_parse_position_non_object_returns_none():
    assert parse_position(b"[1, 2, 3]") is None


def test_parse_position_missing_required_field_returns_none():
    raw = json.dumps({"bus_id": "B1", "route_id": "R1"}).encode()
    assert parse_position(raw) is None


# ---------------------------------------------------------------------------
# Settings (app.py) — env-var validation
# ---------------------------------------------------------------------------
def _set_required_env(monkeypatch, **overrides):
    values = {
        "KAFKA_BROKER_URL": "broker:9092",
        "KAFKA_SASL_USERNAME": "user",
        "KAFKA_SASL_PASSWORD": "pass",
        "INPUT_TOPIC": "in",
        "HEADWAY_TOPIC": "hw",
        "ALERTS_TOPIC": "alerts",
    }
    values.update(overrides)
    for key, value in values.items():
        if value is None:
            monkeypatch.delenv(key, raising=False)
        else:
            monkeypatch.setenv(key, value)


def test_settings_loads_defaults(monkeypatch):
    _set_required_env(monkeypatch)
    settings = Settings()

    assert settings.security_protocol == "SASL_PLAINTEXT"
    assert settings.sasl_mechanism == "SCRAM-SHA-512"
    assert settings.consumer_group == "zuban-kesari_app2_headway"
    assert settings.scheduled_hw_sec == 300.0
    assert settings.loop_length_m == 8000.0
    assert settings.bus_speed_mps == pytest.approx(6.667)
    assert settings.alert_cooldown_sec == 90.0


def test_settings_missing_required_var_raises(monkeypatch):
    _set_required_env(monkeypatch, KAFKA_BROKER_URL=None)
    with pytest.raises(ConfigError):
        Settings()


def test_settings_invalid_numeric_raises(monkeypatch):
    _set_required_env(monkeypatch, SCHEDULED_HW_SEC="not-a-number")
    with pytest.raises(ConfigError):
        Settings()


def test_settings_non_positive_values_raise(monkeypatch):
    _set_required_env(monkeypatch, LOOP_LENGTH_M="0")
    with pytest.raises(ConfigError):
        Settings()


def test_settings_kafka_common_includes_security(monkeypatch):
    _set_required_env(monkeypatch)
    common = Settings().kafka_common()

    assert common["bootstrap_servers"] == "broker:9092"
    assert common["security_protocol"] == "SASL_PLAINTEXT"
    assert common["sasl_mechanism"] == "SCRAM-SHA-512"
    assert common["sasl_plain_username"] == "user"
    assert common["sasl_plain_password"] == "pass"


# ---------------------------------------------------------------------------
# HeadwayProcessor with a mocked producer (no real Kafka)
# ---------------------------------------------------------------------------
class _FakeProducer:
    """Captures produced records instead of talking to Kafka."""

    def __init__(self) -> None:
        self.sent: list[Dict[str, Any]] = []

    async def send_and_wait(self, topic: str, key: bytes, value: bytes) -> None:
        self.sent.append({"topic": topic, "key": key, "value": json.loads(value)})


@pytest.mark.asyncio
async def test_processor_emits_headway_record(monkeypatch):
    """A processed message produces exactly one headway record."""
    from app import HeadwayProcessor

    _set_required_env(monkeypatch)
    settings = Settings()
    producer = _FakeProducer()
    processor = HeadwayProcessor(settings, producer)  # type: ignore[arg-type]

    await processor.process(
        {
            "bus_id": "B1",
            "route_id": "R1",
            "ts": 1000.0,
            "route_pos_pct": 10.0,
            "speed_kmh": 24.0,
            "current_stop_id": "S1",
            "next_stop_id": "S2",
            "at_stop": False,
        }
    )

    assert len(producer.sent) == 1
    assert producer.sent[0]["topic"] == "hw"
    assert producer.sent[0]["key"] == b"R1"


@pytest.mark.asyncio
async def test_processor_emits_alert_when_bunched(monkeypatch):
    """Bunched buses produce a headway record and one alert."""
    from app import HeadwayProcessor

    _set_required_env(monkeypatch)
    settings = Settings()
    producer = _FakeProducer()
    processor = HeadwayProcessor(settings, producer)  # type: ignore[arg-type]

    base = {
        "route_id": "R1",
        "ts": 1000.0,
        "speed_kmh": 24.0,
        "current_stop_id": "S1",
        "next_stop_id": "S2",
        "at_stop": False,
    }
    await processor.process({"bus_id": "LEAD", "route_pos_pct": 10.5, **base})
    await processor.process({"bus_id": "TRAIL", "route_pos_pct": 10.0, **base})

    topics = [record["topic"] for record in producer.sent]
    assert topics == ["hw", "hw", "alerts"]
    assert producer.sent[-1]["value"]["trailing_bus_id"] == "TRAIL"


@pytest.mark.asyncio
async def test_processor_cooldown_suppresses_second_alert(monkeypatch):
    """A second bunched observation within the cooldown emits no alert."""
    from app import HeadwayProcessor

    _set_required_env(monkeypatch)
    settings = Settings()
    producer = _FakeProducer()
    processor = HeadwayProcessor(settings, producer)  # type: ignore[arg-type]

    base = {
        "route_id": "R1",
        "speed_kmh": 24.0,
        "current_stop_id": "S1",
        "next_stop_id": "S2",
        "at_stop": False,
    }
    await processor.process(
        {"bus_id": "LEAD", "ts": 1000.0, "route_pos_pct": 10.5, **base}
    )
    await processor.process(
        {"bus_id": "TRAIL", "ts": 1000.0, "route_pos_pct": 10.0, **base}
    )
    # Same pair, 10s later — still inside the 90s cooldown.
    await processor.process(
        {"bus_id": "TRAIL", "ts": 1010.0, "route_pos_pct": 10.0, **base}
    )

    alert_records = [r for r in producer.sent if r["topic"] == "alerts"]
    assert len(alert_records) == 1


# ---------------------------------------------------------------------------
# parse_ts (app.py) — ISO-8601 and epoch normalisation
# ---------------------------------------------------------------------------
def test_parse_ts_accepts_epoch_seconds():
    assert parse_ts(1000.0) == pytest.approx(1000.0)
    assert parse_ts(1000) == pytest.approx(1000.0)


def test_parse_ts_accepts_epoch_milliseconds():
    """Large epoch values are treated as milliseconds and scaled to seconds."""
    assert parse_ts(1_700_000_000_000) == pytest.approx(1_700_000_000.0)


def test_parse_ts_accepts_numeric_string():
    assert parse_ts("1000") == pytest.approx(1000.0)


def test_parse_ts_accepts_iso_z():
    """The 'Z' suffix from App 1 is parsed as UTC."""
    assert parse_ts("2026-11-28T10:00:05Z") == pytest.approx(1795860005.0)


def test_parse_ts_accepts_iso_offset():
    assert parse_ts("2026-11-28T10:00:05+00:00") == pytest.approx(1795860005.0)


def test_parse_ts_naive_iso_assumed_utc():
    assert parse_ts("2026-11-28T10:00:05") == pytest.approx(1795860005.0)


def test_parse_ts_rejects_garbage():
    with pytest.raises(ValueError):
        parse_ts("not-a-timestamp")


def test_parse_ts_rejects_boolean():
    with pytest.raises(ValueError):
        parse_ts(True)


def test_parse_ts_rejects_unsupported_type():
    with pytest.raises(ValueError):
        parse_ts({"ts": 1})


# ---------------------------------------------------------------------------
# parse_position with ISO-8601 ts
# ---------------------------------------------------------------------------
def test_parse_position_accepts_iso_ts():
    raw = json.dumps(
        {
            "bus_id": "B1",
            "route_id": "R1",
            "ts": "2026-11-28T10:00:05Z",
            "route_pos_pct": 10.0,
        }
    ).encode()
    assert parse_position(raw) is not None


def test_parse_position_rejects_invalid_ts():
    raw = json.dumps(
        {
            "bus_id": "B1",
            "route_id": "R1",
            "ts": "yesterday",
            "route_pos_pct": 10.0,
        }
    ).encode()
    assert parse_position(raw) is None


# ---------------------------------------------------------------------------
# ISO-8601 UTC output
# ---------------------------------------------------------------------------
def test_iso_utc_formats_epoch_as_z_string():
    assert _iso_utc(1795860005.0) == "2026-11-28T10:00:05Z"


def test_headway_payload_ts_is_iso_utc():
    tracker = make_tracker()
    observe(tracker, "LEAD", ts=1795860005.0, pct=20.0)
    result = observe(tracker, "TRAIL", ts=1795860005.0, pct=10.0)

    payload = result.headway_payload()
    assert payload["ts"] == "2026-11-28T10:00:05Z"


def test_alert_payload_ts_is_iso_utc():
    tracker = make_tracker()
    observe(tracker, "LEAD", ts=1795860005.0, pct=10.5)
    result = observe(tracker, "TRAIL", ts=1795860005.0, pct=10.0)

    alert = result.alert_payload("id-1")
    assert alert["ts"] == "2026-11-28T10:00:05Z"


@pytest.mark.asyncio
async def test_processor_accepts_iso_ts_and_emits_iso(monkeypatch):
    """An ISO-8601 input ts is accepted and re-emitted as ISO-8601 UTC."""
    from app import HeadwayProcessor

    _set_required_env(monkeypatch)
    settings = Settings()
    producer = _FakeProducer()
    processor = HeadwayProcessor(settings, producer)  # type: ignore[arg-type]

    await processor.process(
        {
            "bus_id": "B1",
            "route_id": "R1",
            "ts": "2026-11-28T10:00:05Z",
            "route_pos_pct": 10.0,
            "speed_kmh": 24.0,
            "current_stop_id": "S1",
            "next_stop_id": "S2",
            "at_stop": False,
        }
    )

    assert len(producer.sent) == 1
    assert producer.sent[0]["value"]["ts"] == "2026-11-28T10:00:05Z"
