"""Unit tests for the bus-telemetry-simulator connector.

All external I/O (Kafka, wall clock, randomness) is mocked or injected, so the
suite runs hermetically with no broker available.
"""

from __future__ import annotations

import asyncio
import json
import random
from datetime import datetime, timezone

import pytest

import main
from main import (
    BASE_SPEED_KMH,
    BUS_CAPACITY,
    BUS_START,
    JAM_FAST_KMH,
    JAM_SLOW_KMH,
    KMH_TO_MPS,
    ROUTE_LENGTH_M,
    Config,
    ConfigError,
    Simulator,
    build_buses,
    build_producer,
    build_routes,
    run,
    topic_for,
)

FIXED_NOW = datetime(2026, 11, 28, 21, 8, 5, 403000, tzinfo=timezone.utc)
FIXED_TS = "2026-11-28T21:08:05.403Z"

REQUIRED_ENV = {
    "KAFKA_BROKER_URL": "broker:9092",
    "KAFKA_SASL_USERNAME": "svc-user",
    "KAFKA_SASL_PASSWORD": "s3cret",
}


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def make_config(**overrides) -> Config:
    env = dict(REQUIRED_ENV)
    env.update(overrides)
    return Config.from_env(env)


def make_sim(**overrides) -> Simulator:
    routes = build_routes()
    rng = random.Random(1234)
    buses = build_buses(rng)
    kwargs = dict(
        seq_start=1_700_000_000,
        tick_sec=2.0,
        inject_jam=False,
        jam_after_sec=20.0,
        rng=rng,
        clock=lambda: FIXED_NOW,
    )
    kwargs.update(overrides)
    return Simulator(routes, buses, **kwargs)


class FakeProducer:
    """Records every publish; no broker involved."""

    def __init__(self) -> None:
        self.started = False
        self.stopped = False
        self.sent: list[tuple[str, str, dict]] = []

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def send_and_wait(self, topic, value=None, key=None) -> None:
        self.sent.append((topic, key, value))


def sleep_after(stop_event: asyncio.Event, ticks: int):
    calls = {"n": 0}

    async def _sleep(_seconds: float) -> None:
        calls["n"] += 1
        if calls["n"] >= ticks:
            stop_event.set()

    return _sleep


# --------------------------------------------------------------------------- #
# Config
# --------------------------------------------------------------------------- #
def test_config_from_env_happy_path():
    cfg = make_config()
    assert cfg.broker_url == "broker:9092"
    assert cfg.sasl_username == "svc-user"
    assert cfg.sasl_password == "s3cret"


def test_config_applies_documented_defaults():
    cfg = make_config()
    assert cfg.security_protocol == "SASL_PLAINTEXT"
    assert cfg.sasl_mechanism == "SCRAM-SHA-512"
    assert cfg.gps_topic == "zuban-kesari_gps_raw"
    assert cfg.load_topic == "zuban-kesari_load_raw"
    assert cfg.traffic_topic == "zuban-kesari_traffic_events"
    assert cfg.tick_sec == 2.0
    assert cfg.inject_jam is False
    assert cfg.jam_after_sec == 20.0


@pytest.mark.parametrize("missing", sorted(REQUIRED_ENV))
def test_config_missing_required_raises(missing):
    env = dict(REQUIRED_ENV)
    env.pop(missing)
    with pytest.raises(ConfigError) as exc:
        Config.from_env(env)
    assert missing in str(exc.value)


@pytest.mark.parametrize("missing", sorted(REQUIRED_ENV))
def test_config_blank_required_raises(missing):
    env = dict(REQUIRED_ENV)
    env[missing] = "   "
    with pytest.raises(ConfigError):
        Config.from_env(env)


def test_config_overrides_are_honoured():
    cfg = make_config(
        KAFKA_SECURITY_PROTOCOL="SASL_SSL",
        KAFKA_SASL_MECHANISM="PLAIN",
        GPS_TOPIC="gps-x",
        LOAD_TOPIC="load-x",
        TRAFFIC_TOPIC="traffic-x",
        TICK_SEC="5",
        JAM_AFTER_SEC="45",
    )
    assert cfg.security_protocol == "SASL_SSL"
    assert cfg.sasl_mechanism == "PLAIN"
    assert cfg.gps_topic == "gps-x"
    assert cfg.load_topic == "load-x"
    assert cfg.traffic_topic == "traffic-x"
    assert cfg.tick_sec == 5.0
    assert cfg.jam_after_sec == 45.0


@pytest.mark.parametrize("value", ["abc", "2s", ""])
def test_config_invalid_tick_sec(value):
    if value == "":
        assert make_config(TICK_SEC=value).tick_sec == 2.0  # blank -> default
    else:
        with pytest.raises(ConfigError):
            make_config(TICK_SEC=value)


@pytest.mark.parametrize("value", ["0", "-1"])
def test_config_non_positive_tick_sec_raises(value):
    with pytest.raises(ConfigError):
        make_config(TICK_SEC=value)


def test_config_negative_jam_after_raises():
    with pytest.raises(ConfigError):
        make_config(JAM_AFTER_SEC="-5")


@pytest.mark.parametrize(
    "value,expected",
    [("true", True), ("TRUE", True), ("1", True), ("yes", True), ("on", True),
     ("false", False), ("False", False), ("0", False), ("no", False), ("off", False)],
)
def test_config_inject_jam_parsing(value, expected):
    assert make_config(INJECT_JAM=value).inject_jam is expected


def test_config_invalid_bool_raises():
    with pytest.raises(ConfigError):
        make_config(INJECT_JAM="maybe")


# --------------------------------------------------------------------------- #
# Routes
# --------------------------------------------------------------------------- #
def test_build_routes_two_routes_eight_stops_each():
    routes = build_routes()
    assert set(routes) == {"R1", "R2"}
    for route in routes.values():
        assert len(route.stops) == 8
        assert route.length_m == ROUTE_LENGTH_M


def test_route_endpoints_match_spec():
    routes = build_routes()
    assert (routes["R1"].stops[0].lat, routes["R1"].stops[0].lon) == (12.9716, 77.5946)
    assert (routes["R1"].stops[-1].lat, routes["R1"].stops[-1].lon) == (12.9685, 77.5990)
    assert (routes["R2"].stops[0].lat, routes["R2"].stops[0].lon) == (12.9660, 77.5810)
    assert (routes["R2"].stops[-1].lat, routes["R2"].stops[-1].lon) == (12.9635, 77.6010)


def test_stop_ids_and_positions_are_evenly_spaced():
    route = build_routes()["R1"]
    assert [s.stop_id for s in route.stops] == [f"R1-S{i}" for i in range(1, 9)]
    assert [s.position_m for s in route.stops] == [i * 1000.0 for i in range(8)]


def test_stop_at_wraps_around_loop():
    route = build_routes()["R1"]
    assert route.stop_at(0.0).stop_id == "R1-S1"
    assert route.stop_at(1500.0).stop_id == "R1-S2"
    assert route.stop_at(7999.0).stop_id == "R1-S8"
    assert route.stop_at(8000.0).stop_id == "R1-S1"


def test_position_to_latlon_interpolates_between_stops():
    route = build_routes()["R1"]
    assert route.position_to_latlon(0.0) == (12.9716, 77.5946)
    mid = route.position_to_latlon(500.0)
    assert mid[0] < 12.9716 and mid[0] > route.stops[1].lat
    assert route.position_to_latlon(8000.0) == (12.9716, 77.5946)


# --------------------------------------------------------------------------- #
# Buses
# --------------------------------------------------------------------------- #
def test_build_buses_matches_spec():
    buses = build_buses(random.Random(7))
    assert len(buses) == 8
    by_id = {b.bus_id: b for b in buses}
    assert set(by_id) == set(BUS_START)
    for bus_id, (route_id, position) in BUS_START.items():
        assert by_id[bus_id].route_id == route_id
        assert by_id[bus_id].position_m == position
        assert by_id[bus_id].capacity == BUS_CAPACITY
        assert 0 <= by_id[bus_id].passengers <= BUS_CAPACITY


def test_build_buses_is_deterministic_for_a_seed():
    a = build_buses(random.Random(99))
    b = build_buses(random.Random(99))
    assert [x.passengers for x in a] == [x.passengers for x in b]


# --------------------------------------------------------------------------- #
# Simulator - steady state
# --------------------------------------------------------------------------- #
def test_step_emits_gps_and_load_for_every_bus():
    sim = make_sim()
    messages = sim.step(2.0)
    kinds = [m[0] for m in messages]
    assert kinds.count("gps") == 8
    assert kinds.count("load") == 8
    assert "traffic" not in kinds


def test_seq_starts_at_seed_and_increments():
    sim = make_sim(seq_start=1_700_000_000)
    messages = sim.step(2.0)
    seqs = [m[2]["seq"] for m in messages]
    assert seqs[0] == 1_700_000_000
    assert seqs == list(range(1_700_000_000, 1_700_000_000 + len(seqs)))


def test_position_advances_at_base_speed():
    sim = make_sim()
    bus = next(b for b in sim.buses if b.bus_id == "B21")
    sim.step(2.0)
    assert bus.position_m == pytest.approx(BASE_SPEED_KMH * KMH_TO_MPS * 2.0, abs=1e-6)
    assert bus.speed_kmh == BASE_SPEED_KMH


def test_position_wraps_around_loop():
    sim = make_sim()
    bus = next(b for b in sim.buses if b.bus_id == "B14")
    sim.step(100.0)
    expected = (7800.0 + BASE_SPEED_KMH * KMH_TO_MPS * 100.0) % ROUTE_LENGTH_M
    assert bus.position_m == pytest.approx(expected, abs=1e-6)


def test_gps_payload_shape():
    sim = make_sim()
    gps = next(m for m in sim.step(2.0) if m[0] == "gps")
    kind, key, payload = gps
    assert key == payload["bus_id"]
    assert set(payload) == {
        "bus_id", "route_id", "ts", "seq", "lat", "lon", "speed_kmh", "position_m", "stop_id",
    }
    assert payload["ts"] == FIXED_TS
    assert payload["route_id"] in {"R1", "R2"}
    assert payload["stop_id"].startswith(payload["route_id"] + "-S")


def test_load_payload_shape():
    sim = make_sim()
    load = next(m for m in sim.step(2.0) if m[0] == "load")
    kind, key, payload = load
    assert key == payload["bus_id"]
    assert set(payload) == {"bus_id", "route_id", "ts", "seq", "passengers", "capacity"}
    assert payload["capacity"] == 60
    assert 0 <= payload["passengers"] <= 60


def test_ts_is_iso8601_utc():
    sim = make_sim()
    payload = sim.step(2.0)[0][2]
    assert payload["ts"].endswith("Z")
    parsed = datetime.strptime(payload["ts"], "%Y-%m-%dT%H:%M:%S.%fZ")
    assert parsed == FIXED_NOW.replace(tzinfo=None)


def test_naive_clock_is_treated_as_utc():
    sim = make_sim(clock=lambda: datetime(2026, 1, 2, 3, 4, 5, 6000))
    assert sim.step(2.0)[0][2]["ts"] == "2026-01-02T03:04:05.006Z"


def test_passengers_stay_within_capacity_over_many_ticks():
    sim = make_sim()
    for _ in range(500):
        sim.step(2.0)
    assert all(0 <= b.passengers <= b.capacity for b in sim.buses)


# --------------------------------------------------------------------------- #
# Simulator - traffic jam
# --------------------------------------------------------------------------- #
def test_no_jam_when_disabled():
    sim = make_sim(inject_jam=False, jam_after_sec=0.0)
    for _ in range(20):
        assert "traffic" not in [m[0] for m in sim.step(2.0)]
    assert sim.jam_active is False


def test_jam_activates_only_after_threshold():
    sim = make_sim(inject_jam=True, jam_after_sec=20.0)
    for _ in range(9):  # 18s elapsed
        sim.step(2.0)
    assert sim.jam_active is False
    sim.step(2.0)  # 20s elapsed
    assert sim.jam_active is True


def test_jam_event_emitted_exactly_once():
    sim = make_sim(inject_jam=True, jam_after_sec=0.0)
    traffic = [m for m in sim.step(2.0) if m[0] == "traffic"]
    assert len(traffic) == 1
    for _ in range(10):
        assert [m for m in sim.step(2.0) if m[0] == "traffic"] == []


def test_jam_event_payload_fields():
    sim = make_sim(inject_jam=True, jam_after_sec=0.0)
    kind, key, payload = next(m for m in sim.step(2.0) if m[0] == "traffic")
    assert key == "R1"
    assert payload["event_id"] == "TE-JAM-R1S3"
    assert payload["route_id"] == "R1"
    assert payload["stop_id"] == "R1-S3"
    assert payload["delay_sec"] == 180
    assert payload["severity"] == "HIGH"
    assert payload["active"] is True
    assert payload["ts"] == FIXED_TS


def test_jam_slows_b13_inside_band():
    sim = make_sim(inject_jam=True, jam_after_sec=0.0)
    b13 = next(b for b in sim.buses if b.bus_id == "B13")
    b13.position_m = 2000.0
    sim.step(2.0)
    assert b13.speed_kmh == JAM_SLOW_KMH


def test_jam_does_not_slow_b13_outside_band():
    sim = make_sim(inject_jam=True, jam_after_sec=0.0)
    b13 = next(b for b in sim.buses if b.bus_id == "B13")
    b13.position_m = 5000.0
    sim.step(2.0)
    assert b13.speed_kmh == BASE_SPEED_KMH


def test_jam_increases_b13_passengers():
    sim = make_sim(inject_jam=True, jam_after_sec=0.0)
    b13 = next(b for b in sim.buses if b.bus_id == "B13")
    b13.position_m = 2000.0
    b13.passengers = 10
    for _ in range(5):
        b13.position_m = 2000.0  # hold inside the jam band
        sim.step(2.0)
    assert b13.passengers == 15


def test_jam_speeds_b14():
    sim = make_sim(inject_jam=True, jam_after_sec=0.0)
    b14 = next(b for b in sim.buses if b.bus_id == "B14")
    sim.step(2.0)
    assert b14.speed_kmh == JAM_FAST_KMH


def test_bunching_forms_within_three_minutes():
    sim = make_sim(inject_jam=True, jam_after_sec=20.0)
    b13 = next(b for b in sim.buses if b.bus_id == "B13")
    b14 = next(b for b in sim.buses if b.bus_id == "B14")
    min_gap = ROUTE_LENGTH_M
    for _ in range(120):  # 240s at 2s per tick
        sim.step(2.0)
        gap = (b13.position_m - b14.position_m) % ROUTE_LENGTH_M
        min_gap = min(min_gap, gap)
    assert min_gap < 200.0


# --------------------------------------------------------------------------- #
# Kafka plumbing
# --------------------------------------------------------------------------- #
def test_topic_for_maps_every_kind():
    cfg = make_config(GPS_TOPIC="g", LOAD_TOPIC="l", TRAFFIC_TOPIC="t")
    assert topic_for(cfg, "gps") == "g"
    assert topic_for(cfg, "load") == "l"
    assert topic_for(cfg, "traffic") == "t"


def test_build_producer_passes_sasl_config(monkeypatch):
    captured = {}

    class DummyProducer:
        def __init__(self, **kwargs):
            captured.update(kwargs)

    monkeypatch.setattr(main, "AIOKafkaProducer", DummyProducer)
    cfg = make_config()
    build_producer(cfg)

    assert captured["bootstrap_servers"] == "broker:9092"
    assert captured["security_protocol"] == "SASL_PLAINTEXT"
    assert captured["sasl_mechanism"] == "SCRAM-SHA-512"
    assert captured["sasl_plain_username"] == "svc-user"
    assert captured["sasl_plain_password"] == "s3cret"
    assert captured["acks"] == "all"
    assert captured["enable_idempotence"] is True
    # serializers must produce bytes
    assert captured["value_serializer"]({"a": 1}) == b'{"a":1}'
    assert captured["key_serializer"]("k") == b"k"
    assert captured["key_serializer"](None) is None


def test_run_publishes_to_configured_topics():
    cfg = make_config(GPS_TOPIC="g", LOAD_TOPIC="l", TRAFFIC_TOPIC="t")
    sim = make_sim()
    producer = FakeProducer()
    stop_event = asyncio.Event()

    asyncio.run(run(cfg, producer, stop_event, sim, sleep=sleep_after(stop_event, 1)))

    assert producer.started and producer.stopped
    topics = {topic for topic, _, _ in producer.sent}
    assert topics == {"g", "l"}
    assert len(producer.sent) == 16
    for topic, key, payload in producer.sent:
        assert isinstance(key, str) and key
        json.dumps(payload)  # payloads must be JSON-serialisable


def test_run_emits_traffic_event_when_jam_active():
    cfg = make_config(TRAFFIC_TOPIC="t")
    sim = make_sim(inject_jam=True, jam_after_sec=0.0)
    producer = FakeProducer()
    stop_event = asyncio.Event()

    asyncio.run(run(cfg, producer, stop_event, sim, sleep=sleep_after(stop_event, 1)))

    traffic = [p for topic, _, p in producer.sent if topic == "t"]
    assert len(traffic) == 1
    assert traffic[0]["event_id"] == "TE-JAM-R1S3"


def test_run_stops_immediately_when_event_already_set():
    cfg = make_config()
    sim = make_sim()
    producer = FakeProducer()
    stop_event = asyncio.Event()
    stop_event.set()

    asyncio.run(run(cfg, producer, stop_event, sim, sleep=sleep_after(stop_event, 1)))

    assert producer.started and producer.stopped
    assert producer.sent == []


def test_run_closes_producer_on_failure():
    cfg = make_config()
    sim = make_sim()
    stop_event = asyncio.Event()

    class BoomProducer(FakeProducer):
        async def send_and_wait(self, topic, value=None, key=None):
            raise RuntimeError("broker down")

    producer = BoomProducer()
    with pytest.raises(RuntimeError):
        asyncio.run(run(cfg, producer, stop_event, sim, sleep=sleep_after(stop_event, 1)))
    assert producer.stopped is True


# --------------------------------------------------------------------------- #
# Entrypoint
# --------------------------------------------------------------------------- #
def test_main_returns_2_on_config_error(monkeypatch):
    monkeypatch.setattr(main, "Config", type("C", (), {"from_env": staticmethod(
        lambda: (_ for _ in ()).throw(ConfigError("boom")))}))
    assert main.main([]) == 2


def test_main_runs_and_returns_zero(monkeypatch):
    cfg = make_config()
    monkeypatch.setattr(main.Config, "from_env", staticmethod(lambda: cfg))

    async def fake_amain(_cfg):
        return None

    monkeypatch.setattr(main, "_amain", fake_amain)
    assert main.main([]) == 0
