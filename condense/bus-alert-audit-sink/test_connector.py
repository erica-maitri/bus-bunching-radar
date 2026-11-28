"""Hermetic unit tests for the bus-alert-audit-sink connector.

No real Kafka broker and no network are used. The aiokafka consumer is
replaced with an in-memory fake, and the HTTP layer is exercised through
in-memory stream fakes.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from connector import (  # noqa: E402
    AUDIT_FIELDS,
    AlertAuditConnector,
    AuditState,
    AuditWriter,
    Config,
    ConfigError,
    build_audit_record,
)
from http_server import HttpServer  # noqa: E402


# --------------------------------------------------------------------------- #
# Helpers and fakes
# --------------------------------------------------------------------------- #
def make_config(tmp_path, **overrides) -> Config:
    values = dict(
        kafka_broker_url="broker:9092",
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="SCRAM-SHA-512",
        sasl_username="user",
        sasl_password="secret",
        consumer_group="grp",
        alerts_topic="alerts",
        metrics_topic="metrics",
        audit_log_path=str(tmp_path / "audit.jsonl"),
        http_port=8080,
    )
    values.update(overrides)
    return Config(**values)


def make_connector(tmp_path, state=None, **overrides):
    config = make_config(tmp_path, **overrides)
    state = state if state is not None else AuditState()
    writer = AuditWriter(config.audit_log_path)
    return AlertAuditConnector(config, state, writer=writer), state, config


def alert_payload(alert_id="a-1", **extra):
    payload = {
        "alert_id": alert_id,
        "route_id": "R1",
        "severity": "high",
        "severity_score": 0.87,
        "recommended_action": "hold",
        "hold_sec": 120,
        "est_wait_reduction_pct": 12.5,
    }
    payload.update(extra)
    return payload


def read_jsonl(path):
    with open(path, "r", encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]


class FakeMessage:
    def __init__(self, topic, value):
        self.topic = topic
        self.value = value


class FakeConsumer:
    """Minimal async-iterable stand-in for AIOKafkaConsumer."""

    def __init__(self, messages):
        self._messages = list(messages)
        self.started = False
        self.stopped = False

    async def start(self):
        self.started = True

    async def stop(self):
        self.stopped = True

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self._messages:
            raise StopAsyncIteration
        return self._messages.pop(0)


class FakeReader:
    def __init__(self, data: bytes):
        self._lines = data.splitlines(keepends=True)
        self._index = 0

    async def readline(self):
        if self._index >= len(self._lines):
            return b""
        line = self._lines[self._index]
        self._index += 1
        return line


class FakeWriter:
    def __init__(self):
        self.buffer = b""
        self.closed = False

    def write(self, data):
        self.buffer += data

    async def drain(self):
        return None

    def close(self):
        self.closed = True

    async def wait_closed(self):
        return None


# --------------------------------------------------------------------------- #
# Config
# --------------------------------------------------------------------------- #
def test_config_from_env_applies_defaults():
    env = {
        "KAFKA_BROKER_URL": "b:9092",
        "KAFKA_SASL_USERNAME": "u",
        "KAFKA_SASL_PASSWORD": "p",
    }
    cfg = Config.from_env(env)
    assert cfg.kafka_broker_url == "b:9092"
    assert cfg.security_protocol == "SASL_PLAINTEXT"
    assert cfg.sasl_mechanism == "SCRAM-SHA-512"
    assert cfg.consumer_group == "zuban-kesari_app5_audit"
    assert cfg.alerts_topic == "zuban-kesari_alerts_enriched"
    assert cfg.metrics_topic == "zuban-kesari_metrics"
    assert cfg.audit_log_path == "/tmp/alert_audit.jsonl"
    assert cfg.http_port == 8080


def test_config_from_env_overrides():
    env = {
        "KAFKA_BROKER_URL": "b:9092",
        "KAFKA_SASL_USERNAME": "u",
        "KAFKA_SASL_PASSWORD": "p",
        "HTTP_PORT": "9999",
        "ALERTS_TOPIC": "custom-alerts",
    }
    cfg = Config.from_env(env)
    assert cfg.http_port == 9999
    assert cfg.alerts_topic == "custom-alerts"


def test_config_missing_required_raises():
    with pytest.raises(ConfigError) as exc:
        Config.from_env({"KAFKA_BROKER_URL": "b:9092"})
    message = str(exc.value)
    assert "KAFKA_SASL_USERNAME" in message
    assert "KAFKA_SASL_PASSWORD" in message


def test_config_invalid_port_raises():
    env = {
        "KAFKA_BROKER_URL": "b",
        "KAFKA_SASL_USERNAME": "u",
        "KAFKA_SASL_PASSWORD": "p",
        "HTTP_PORT": "not-a-port",
    }
    with pytest.raises(ConfigError):
        Config.from_env(env)


# --------------------------------------------------------------------------- #
# Audit record shape
# --------------------------------------------------------------------------- #
def test_build_audit_record_has_exact_fields_in_order():
    record = build_audit_record(alert_payload(), received_utc="2026-01-01T00:00:00+00:00")
    assert list(record.keys()) == list(AUDIT_FIELDS) + ["received_utc"]
    assert record["alert_id"] == "a-1"
    assert record["route_id"] == "R1"
    assert record["severity"] == "high"
    assert record["severity_score"] == 0.87
    assert record["recommended_action"] == "hold"
    assert record["hold_sec"] == 120
    assert record["est_wait_reduction_pct"] == 12.5
    assert record["received_utc"] == "2026-01-01T00:00:00+00:00"


def test_build_audit_record_generates_utc_timestamp():
    record = build_audit_record(alert_payload())
    assert record["received_utc"].endswith("+00:00")


def test_build_audit_record_missing_fields_become_none():
    record = build_audit_record({"alert_id": "x"})
    assert record["alert_id"] == "x"
    assert record["route_id"] is None
    assert record["severity"] is None
    assert record["hold_sec"] is None


# --------------------------------------------------------------------------- #
# JSONL appending
# --------------------------------------------------------------------------- #
def test_audit_writer_appends_jsonl_lines(tmp_path):
    path = tmp_path / "audit.jsonl"
    writer = AuditWriter(str(path))
    writer.append({"a": 1})
    writer.append({"b": 2})
    writer.close()
    assert read_jsonl(str(path)) == [{"a": 1}, {"b": 2}]


def test_alert_message_appends_jsonl(tmp_path):
    async def scenario():
        connector, _state, config = make_connector(tmp_path)
        await connector.process_message("alerts", json.dumps(alert_payload("a-1")).encode())
        await connector.process_message("alerts", json.dumps(alert_payload("a-2")).encode())
        await connector.stop()
        return config

    config = asyncio.run(scenario())
    records = read_jsonl(config.audit_log_path)
    assert [r["alert_id"] for r in records] == ["a-1", "a-2"]
    assert set(records[0].keys()) == set(AUDIT_FIELDS) | {"received_utc"}


def test_alert_logs_structured_summary(tmp_path, caplog):
    async def scenario():
        connector, _state, _config = make_connector(tmp_path)
        await connector.process_message("alerts", json.dumps(alert_payload("a-1")))
        await connector.stop()

    with caplog.at_level(logging.INFO, logger="bus_alert_audit_sink"):
        asyncio.run(scenario())
    messages = [record.getMessage() for record in caplog.records]
    assert any(
        '"event": "alert_audit"' in m and '"alert_id": "a-1"' in m for m in messages
    )


# --------------------------------------------------------------------------- #
# Bounded history (deque eviction)
# --------------------------------------------------------------------------- #
def test_history_deque_evicts_oldest_beyond_200(tmp_path):
    async def scenario():
        connector, state, _config = make_connector(tmp_path)
        for i in range(250):
            await connector.process_message("alerts", json.dumps(alert_payload(f"a-{i}")))
        history = await state.history()
        summary = await state.summary()
        await connector.stop()
        return history, summary

    history, summary = asyncio.run(scenario())
    assert len(history) == 200
    assert history[0]["alert_id"] == "a-50"
    assert history[-1]["alert_id"] == "a-249"
    assert summary["total_alerts"] == 250
    assert summary["severity_counts"]["high"] == 250


def test_history_under_limit_keeps_all(tmp_path):
    async def scenario():
        connector, state, _config = make_connector(tmp_path)
        for i in range(5):
            await connector.process_message("alerts", json.dumps(alert_payload(f"a-{i}")))
        history = await state.history()
        await connector.stop()
        return history

    history = asyncio.run(scenario())
    assert [a["alert_id"] for a in history] == [f"a-{i}" for i in range(5)]


# --------------------------------------------------------------------------- #
# Latest metrics per route
# --------------------------------------------------------------------------- #
def test_metrics_latest_value_wins_per_route(tmp_path):
    async def scenario():
        connector, state, _config = make_connector(tmp_path)
        await connector.process_message("metrics", json.dumps({"route_id": "R1", "kpi": 1}))
        await connector.process_message("metrics", json.dumps({"route_id": "R1", "kpi": 2}))
        await connector.process_message("metrics", json.dumps({"route_id": "R2", "kpi": 9}))
        summary = await state.summary()
        await connector.stop()
        return summary

    summary = asyncio.run(scenario())
    assert set(summary["route_metrics"]) == {"R1", "R2"}
    assert summary["route_metrics"]["R1"]["kpi"] == 2
    assert summary["route_metrics"]["R2"]["kpi"] == 9


def test_metrics_without_route_id_ignored(tmp_path):
    async def scenario():
        connector, state, _config = make_connector(tmp_path)
        await connector.process_message("metrics", json.dumps({"kpi": 1}))
        summary = await state.summary()
        await connector.stop()
        return summary

    summary = asyncio.run(scenario())
    assert summary["route_metrics"] == {}


# --------------------------------------------------------------------------- #
# Malformed message handling
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    "raw",
    [
        b"not json at all",
        b"{bad json",
        b"[1, 2, 3]",
        b'"a bare string"',
        b"\xff\xfe\x00\x01",
        None,
        123,
    ],
)
def test_malformed_messages_are_ignored(tmp_path, raw):
    async def scenario():
        connector, state, config = make_connector(tmp_path)
        await connector.process_message("alerts", raw)
        history = await state.history()
        await connector.stop()
        return history, config

    history, config = asyncio.run(scenario())
    assert history == []
    assert not os.path.exists(config.audit_log_path)


def test_malformed_then_valid_message_still_processed(tmp_path):
    async def scenario():
        connector, state, config = make_connector(tmp_path)
        await connector.process_message("alerts", b"garbage")
        await connector.process_message("alerts", json.dumps(alert_payload("a-ok")))
        history = await state.history()
        await connector.stop()
        return history, config

    history, config = asyncio.run(scenario())
    assert [a["alert_id"] for a in history] == ["a-ok"]
    assert len(read_jsonl(config.audit_log_path)) == 1


def test_unknown_topic_is_ignored(tmp_path):
    async def scenario():
        connector, state, _config = make_connector(tmp_path)
        await connector.process_message("some-other-topic", json.dumps(alert_payload("a-1")))
        history = await state.history()
        await connector.stop()
        return history

    assert asyncio.run(scenario()) == []


# --------------------------------------------------------------------------- #
# Consumer wiring and loop
# --------------------------------------------------------------------------- #
def test_build_consumer_passes_sasl_config(tmp_path, monkeypatch):
    captured = {}

    class RecordingConsumer:
        def __init__(self, *topics, **kwargs):
            captured["topics"] = topics
            captured["kwargs"] = kwargs

    monkeypatch.setattr("connector.AIOKafkaConsumer", RecordingConsumer)
    connector = AlertAuditConnector(make_config(tmp_path), AuditState())
    connector._build_consumer()

    assert set(captured["topics"]) == {"alerts", "metrics"}
    kwargs = captured["kwargs"]
    assert kwargs["bootstrap_servers"] == "broker:9092"
    assert kwargs["group_id"] == "grp"
    assert kwargs["security_protocol"] == "SASL_PLAINTEXT"
    assert kwargs["sasl_mechanism"] == "SCRAM-SHA-512"
    assert kwargs["sasl_plain_username"] == "user"
    assert kwargs["sasl_plain_password"] == "secret"


def test_build_consumer_constructs_real_aiokafka_consumer(tmp_path):
    from aiokafka import AIOKafkaConsumer

    async def scenario():
        connector = AlertAuditConnector(make_config(tmp_path), AuditState())
        consumer = connector._build_consumer()
        client = consumer._client
        info = {
            "topics": set(client._topics),
            "bootstrap": client._bootstrap_servers,
            "security": client._security_protocol,
            "mechanism": client._sasl_mechanism,
            "username": client._sasl_plain_username,
        }
        consumer._closed = True  # avoid ResourceWarning on GC
        return consumer, info

    consumer, info = asyncio.run(scenario())
    assert isinstance(consumer, AIOKafkaConsumer)
    assert info["topics"] == {"alerts", "metrics"}
    assert info["bootstrap"] == "broker:9092"
    assert info["security"] == "SASL_PLAINTEXT"
    assert info["mechanism"] == "SCRAM-SHA-512"
    assert info["username"] == "user"


def test_consumer_loop_processes_messages_and_stops(tmp_path):
    async def scenario():
        config = make_config(tmp_path)
        state = AuditState()
        messages = [
            FakeMessage("alerts", json.dumps(alert_payload("a-1")).encode()),
            FakeMessage("metrics", json.dumps({"route_id": "R1", "kpi": 5}).encode()),
            FakeMessage("alerts", b"broken"),
        ]
        consumer = FakeConsumer(messages)
        connector = AlertAuditConnector(config, state, consumer_factory=lambda: consumer)
        await connector.start()
        await connector.task
        history = await state.history()
        summary = await state.summary()
        await connector.stop()
        return history, summary, consumer, config

    history, summary, consumer, config = asyncio.run(scenario())
    assert consumer.started is True
    assert consumer.stopped is True
    assert [a["alert_id"] for a in history] == ["a-1"]
    assert summary["route_metrics"]["R1"]["kpi"] == 5
    assert len(read_jsonl(config.audit_log_path)) == 1


# --------------------------------------------------------------------------- #
# HTTP handlers
# --------------------------------------------------------------------------- #
def test_http_health():
    async def scenario():
        server = HttpServer("127.0.0.1", 0, AuditState())
        return await server.route("GET", "/health")

    status, payload = asyncio.run(scenario())
    assert status == 200
    assert payload["status"] == "ok"


def test_http_history(tmp_path):
    async def scenario():
        connector, state, _config = make_connector(tmp_path)
        await connector.process_message("alerts", json.dumps(alert_payload("a-1")))
        server = HttpServer("127.0.0.1", 0, state)
        result = await server.route("GET", "/history")
        await connector.stop()
        return result

    status, payload = asyncio.run(scenario())
    assert status == 200
    assert payload["count"] == 1
    assert payload["alerts"][0]["alert_id"] == "a-1"


def test_http_summary(tmp_path):
    async def scenario():
        connector, state, _config = make_connector(tmp_path)
        await connector.process_message("alerts", json.dumps(alert_payload("a-1", severity="high")))
        await connector.process_message("alerts", json.dumps(alert_payload("a-2", severity="low")))
        await connector.process_message("metrics", json.dumps({"route_id": "R1", "kpi": 3}))
        server = HttpServer("127.0.0.1", 0, state)
        result = await server.route("GET", "/summary")
        await connector.stop()
        return result

    status, payload = asyncio.run(scenario())
    assert status == 200
    assert payload["total_alerts"] == 2
    assert payload["severity_counts"] == {"high": 1, "low": 1}
    assert payload["route_metrics"]["R1"]["kpi"] == 3


def test_http_unknown_path_returns_404():
    async def scenario():
        server = HttpServer("127.0.0.1", 0, AuditState())
        return await server.route("GET", "/nope")

    status, _payload = asyncio.run(scenario())
    assert status == 404


def test_http_non_get_returns_405():
    async def scenario():
        server = HttpServer("127.0.0.1", 0, AuditState())
        return await server.route("POST", "/health")

    status, _payload = asyncio.run(scenario())
    assert status == 405


def test_http_handle_client_writes_json_response(tmp_path):
    async def scenario():
        connector, state, _config = make_connector(tmp_path)
        await connector.process_message("alerts", json.dumps(alert_payload("a-1")))
        server = HttpServer("127.0.0.1", 0, state)
        reader = FakeReader(b"GET /history HTTP/1.1\r\nHost: x\r\n\r\n")
        writer = FakeWriter()
        await server._handle_client(reader, writer)
        await connector.stop()
        return writer

    writer = asyncio.run(scenario())
    assert writer.closed is True
    head, _, body = writer.buffer.partition(b"\r\n\r\n")
    assert b"HTTP/1.1 200 OK" in head
    assert b"Content-Type: application/json" in head
    payload = json.loads(body)
    assert payload["count"] == 1


def test_http_handle_client_strips_query_string():
    async def scenario():
        server = HttpServer("127.0.0.1", 0, AuditState())
        reader = FakeReader(b"GET /health?verbose=1 HTTP/1.1\r\n\r\n")
        writer = FakeWriter()
        await server._handle_client(reader, writer)
        return writer

    writer = asyncio.run(scenario())
    assert b"HTTP/1.1 200 OK" in writer.buffer
