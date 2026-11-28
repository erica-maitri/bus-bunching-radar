"""Kafka consumer and audit state for the bus-alert-audit-sink connector.

The connector subscribes to an enriched-alerts topic and a route-metrics topic
in a single consumer group. Enriched alerts are persisted as JSONL audit
records and kept in a bounded in-memory history; route metrics are kept as a
latest-value-per-route map. All state is mutated from a single asyncio event
loop and guarded by an ``asyncio.Lock`` so the HTTP handlers can read a
consistent snapshot.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import threading
from collections import Counter, deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Deque, Dict, Mapping, Optional

from aiokafka import AIOKafkaConsumer

logger = logging.getLogger("bus_alert_audit_sink")

#: Number of most-recent alerts retained in memory (oldest evicted first).
HISTORY_SIZE = 200

#: Fields copied verbatim from an enriched alert into the audit record.
AUDIT_FIELDS = (
    "alert_id",
    "route_id",
    "severity",
    "severity_score",
    "recommended_action",
    "hold_sec",
    "est_wait_reduction_pct",
)

_REQUIRED_ENV = ("KAFKA_BROKER_URL", "KAFKA_SASL_USERNAME", "KAFKA_SASL_PASSWORD")


class ConfigError(RuntimeError):
    """Raised when required configuration is missing or invalid."""


@dataclass(frozen=True)
class Config:
    """Runtime configuration sourced entirely from environment variables."""

    kafka_broker_url: str
    security_protocol: str
    sasl_mechanism: str
    sasl_username: str
    sasl_password: str
    consumer_group: str
    alerts_topic: str
    metrics_topic: str
    audit_log_path: str
    http_port: int

    @classmethod
    def from_env(cls, env: Optional[Mapping[str, str]] = None) -> "Config":
        """Build a config from ``env`` (defaults to ``os.environ``).

        Fails fast with :class:`ConfigError` when a required variable is
        missing or a value cannot be parsed.
        """
        source: Mapping[str, str] = os.environ if env is None else env

        missing = [name for name in _REQUIRED_ENV if not source.get(name)]
        if missing:
            raise ConfigError(
                "Missing required environment variable(s): " + ", ".join(missing)
            )

        raw_port = source.get("HTTP_PORT", "8080")
        try:
            http_port = int(raw_port)
        except (TypeError, ValueError) as exc:
            raise ConfigError(f"HTTP_PORT must be an integer, got {raw_port!r}") from exc
        if not 0 < http_port < 65536:
            raise ConfigError(f"HTTP_PORT out of range: {http_port}")

        return cls(
            kafka_broker_url=source["KAFKA_BROKER_URL"],
            security_protocol=source.get("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
            sasl_mechanism=source.get("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
            sasl_username=source["KAFKA_SASL_USERNAME"],
            sasl_password=source["KAFKA_SASL_PASSWORD"],
            consumer_group=source.get("CONSUMER_GROUP", "zuban-kesari_app5_audit"),
            alerts_topic=source.get("ALERTS_TOPIC", "zuban-kesari_alerts_enriched"),
            metrics_topic=source.get("METRICS_TOPIC", "zuban-kesari_metrics"),
            audit_log_path=source.get("AUDIT_LOG_PATH", "/tmp/alert_audit.jsonl"),
            http_port=http_port,
        )


def build_audit_record(
    payload: Mapping[str, Any], received_utc: Optional[str] = None
) -> Dict[str, Any]:
    """Return an audit record with exactly the required fields, in order."""
    record: Dict[str, Any] = {field: payload.get(field) for field in AUDIT_FIELDS}
    record["received_utc"] = received_utc or datetime.now(timezone.utc).isoformat()
    return record


class AuditWriter:
    """Append-only JSONL writer.

    The file handle is opened lazily on first write and kept open for the
    lifetime of the connector. A ``threading.Lock`` guards writes because the
    append is dispatched through ``asyncio.to_thread``.
    """

    def __init__(self, path: str) -> None:
        self._path = path
        self._file = None
        self._lock = threading.Lock()

    @property
    def path(self) -> str:
        return self._path

    def append(self, record: Mapping[str, Any]) -> None:
        line = json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n"
        with self._lock:
            if self._file is None:
                self._file = open(self._path, "a", encoding="utf-8")
            self._file.write(line)
            self._file.flush()

    def close(self) -> None:
        with self._lock:
            if self._file is not None:
                self._file.close()
                self._file = None


class AuditState:
    """In-memory state shared between the consumer and the HTTP server."""

    def __init__(self, history_size: int = HISTORY_SIZE) -> None:
        self._history_size = history_size
        self._alerts: Deque[Dict[str, Any]] = deque(maxlen=history_size)
        self._route_metrics: Dict[str, Dict[str, Any]] = {}
        self._severity_counts: Counter = Counter()
        self._total_alerts = 0
        self._lock = asyncio.Lock()

    @property
    def history_size(self) -> int:
        return self._history_size

    async def add_alert(self, record: Mapping[str, Any]) -> None:
        severity = record.get("severity")
        key = severity if isinstance(severity, str) and severity else "unknown"
        async with self._lock:
            self._alerts.append(dict(record))
            self._total_alerts += 1
            self._severity_counts[key] += 1

    async def update_route_metrics(self, route_id: str, metrics: Mapping[str, Any]) -> None:
        async with self._lock:
            self._route_metrics[route_id] = dict(metrics)

    async def history(self) -> list:
        async with self._lock:
            return [dict(alert) for alert in self._alerts]

    async def summary(self) -> Dict[str, Any]:
        async with self._lock:
            return {
                "total_alerts": self._total_alerts,
                "severity_counts": dict(self._severity_counts),
                "route_metrics": {k: dict(v) for k, v in self._route_metrics.items()},
            }


class AlertAuditConnector:
    """Consumes alerts + metrics and maintains the audit state."""

    def __init__(
        self,
        config: Config,
        state: AuditState,
        writer: Optional[AuditWriter] = None,
        consumer_factory: Optional[Callable[[], Any]] = None,
    ) -> None:
        self._config = config
        self._state = state
        self._writer = writer or AuditWriter(config.audit_log_path)
        self._consumer_factory = consumer_factory or self._build_consumer
        self._consumer: Any = None
        self._task: Optional[asyncio.Task] = None

    @property
    def task(self) -> Optional[asyncio.Task]:
        return self._task

    @property
    def state(self) -> AuditState:
        return self._state

    def _build_consumer(self) -> AIOKafkaConsumer:
        return AIOKafkaConsumer(
            self._config.alerts_topic,
            self._config.metrics_topic,
            bootstrap_servers=self._config.kafka_broker_url,
            group_id=self._config.consumer_group,
            security_protocol=self._config.security_protocol,
            sasl_mechanism=self._config.sasl_mechanism,
            sasl_plain_username=self._config.sasl_username,
            sasl_plain_password=self._config.sasl_password,
            enable_auto_commit=True,
            auto_offset_reset="earliest",
        )

    async def start(self) -> None:
        self._consumer = self._consumer_factory()
        await self._consumer.start()
        self._task = asyncio.create_task(self._consume_loop(), name="audit-consumer")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        if self._consumer is not None:
            await self._consumer.stop()
            self._consumer = None
        self._writer.close()

    async def _consume_loop(self) -> None:
        try:
            async for message in self._consumer:
                await self.process_message(message.topic, message.value)
        except asyncio.CancelledError:
            raise
        except Exception:  # pragma: no cover - defensive
            logger.exception("consumer loop terminated unexpectedly")
            raise

    async def process_message(self, topic: str, raw_value: Any) -> None:
        """Decode and dispatch a single Kafka message."""
        payload = self._decode(raw_value)
        if payload is None:
            return
        if topic == self._config.alerts_topic:
            await self._handle_alert(payload)
        elif topic == self._config.metrics_topic:
            await self._handle_metrics(payload)
        else:
            logger.warning(
                json.dumps({"event": "unknown_topic", "topic": topic})
            )

    @staticmethod
    def _decode(raw_value: Any) -> Optional[Dict[str, Any]]:
        if raw_value is None:
            logger.warning(json.dumps({"event": "malformed_message", "reason": "empty payload"}))
            return None
        if isinstance(raw_value, (bytes, bytearray)):
            try:
                raw_value = bytes(raw_value).decode("utf-8")
            except UnicodeDecodeError:
                logger.warning(
                    json.dumps({"event": "malformed_message", "reason": "invalid utf-8"})
                )
                return None
        if not isinstance(raw_value, str):
            logger.warning(
                json.dumps({"event": "malformed_message", "reason": "unsupported payload type"})
            )
            return None
        try:
            payload = json.loads(raw_value)
        except json.JSONDecodeError:
            logger.warning(json.dumps({"event": "malformed_message", "reason": "invalid json"}))
            return None
        if not isinstance(payload, dict):
            logger.warning(
                json.dumps({"event": "malformed_message", "reason": "payload is not an object"})
            )
            return None
        return payload

    async def _handle_alert(self, payload: Mapping[str, Any]) -> None:
        record = build_audit_record(payload)
        await asyncio.to_thread(self._writer.append, record)
        await self._state.add_alert(record)
        logger.info(json.dumps({"event": "alert_audit", **record}, default=str))

    async def _handle_metrics(self, payload: Mapping[str, Any]) -> None:
        route_id = payload.get("route_id")
        if route_id is None:
            logger.warning(json.dumps({"event": "metrics_missing_route_id"}))
            return
        await self._state.update_route_metrics(str(route_id), payload)
