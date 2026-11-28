"""Bus headway / bunching detector — Condense custom transform.

Consumes cleaned bus position events, computes the actual headway between
buses on each route, and emits headway records plus bunching/large-gap alerts.

Runtime model
-------------
- Runs as a lightweight, stateless-per-restart asyncio service on Kubernetes.
- All configuration comes from environment variables (see ``env_variables.json``).
- State is in memory only and therefore resets on restart.
- Handles SIGTERM/SIGINT for graceful shutdown: stop consuming, flush and
  close the producer, then close the consumer.

Kafka
-----
- Security: SASL_PLAINTEXT with SCRAM-SHA-512 by default, all env-driven.
- At-least-once semantics: offsets are committed manually *after* the headway
  and alert records for a message have been successfully produced.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaError

from headway_logic import HeadwayResult, HeadwayTracker

# ---------------------------------------------------------------------------
# Logging — structured-ish single-line records suitable for log aggregation.
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("bus-headway-detector")


class ConfigError(RuntimeError):
    """Raised when required configuration is missing or invalid."""


def _require_env(name: str) -> str:
    """Fetch a required environment variable or fail fast with a clear error."""
    value = os.getenv(name)
    if value is None or value.strip() == "":
        raise ConfigError(f"Required environment variable {name} is not set")
    return value.strip()


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name, str(default))
    try:
        return float(raw)
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from exc


class Settings:
    """Runtime configuration resolved from environment variables."""

    def __init__(self) -> None:
        self.broker_url = _require_env("KAFKA_BROKER_URL")
        self.security_protocol = os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
        self.sasl_mechanism = os.getenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")
        self.sasl_username = _require_env("KAFKA_SASL_USERNAME")
        self.sasl_password = _require_env("KAFKA_SASL_PASSWORD")

        self.consumer_group = os.getenv(
            "CONSUMER_GROUP", "zuban-kesari_app2_headway"
        )
        self.input_topic = _require_env("INPUT_TOPIC")
        self.headway_topic = _require_env("HEADWAY_TOPIC")
        self.alerts_topic = _require_env("ALERTS_TOPIC")

        self.scheduled_hw_sec = _env_float("SCHEDULED_HW_SEC", 300.0)
        self.loop_length_m = _env_float("LOOP_LENGTH_M", 8000.0)
        self.bus_speed_mps = _env_float("BUS_SPEED_MPS", 6.667)
        self.alert_cooldown_sec = _env_float("ALERT_COOLDOWN_SEC", 90.0)

        if self.scheduled_hw_sec <= 0:
            raise ConfigError("SCHEDULED_HW_SEC must be greater than 0")
        if self.loop_length_m <= 0:
            raise ConfigError("LOOP_LENGTH_M must be greater than 0")
        if self.bus_speed_mps <= 0:
            raise ConfigError("BUS_SPEED_MPS must be greater than 0")

    def kafka_common(self) -> Dict[str, Any]:
        """Shared Kafka client options (security + bootstrap)."""
        return {
            "bootstrap_servers": self.broker_url,
            "security_protocol": self.security_protocol,
            "sasl_mechanism": self.sasl_mechanism,
            "sasl_plain_username": self.sasl_username,
            "sasl_plain_password": self.sasl_password,
        }


def _epoch_to_seconds(value: float) -> float:
    """Normalise an epoch number to seconds.

    Epoch values this large are milliseconds (a seconds value would be far in
    the future), so they are divided down to seconds.
    """
    if abs(value) >= 1e11:
        return value / 1000.0
    return value


def parse_ts(value: Any) -> float:
    """Normalise a ``ts`` field to epoch seconds (float).

    Accepts both formats produced upstream:

    - epoch numbers (seconds, or milliseconds when the magnitude is large),
      including numeric strings;
    - ISO-8601 strings, e.g. ``"2026-11-28T10:00:05Z"`` or with an explicit
      UTC offset. Naive ISO strings are assumed to be UTC.

    Raises :class:`ValueError` for anything that cannot be interpreted.
    """
    if isinstance(value, bool):
        raise ValueError("ts must not be a boolean")

    if isinstance(value, (int, float)):
        return _epoch_to_seconds(float(value))

    if isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError("ts is empty")
        # Numeric string -> epoch number.
        try:
            return _epoch_to_seconds(float(text))
        except ValueError:
            pass
        # ISO-8601, tolerating a trailing 'Z' (which fromisoformat rejects on
        # older Python versions).
        iso = text[:-1] + "+00:00" if text[-1] in ("Z", "z") else text
        try:
            parsed = datetime.fromisoformat(iso)
        except ValueError as exc:
            raise ValueError(f"Unrecognised ts format: {value!r}") from exc
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.timestamp()

    raise ValueError(f"Unsupported ts type: {type(value).__name__}")


def parse_position(raw: bytes) -> Optional[Dict[str, Any]]:
    """Decode and validate an input position message.

    Returns ``None`` (and logs) for anything that cannot be processed, so a
    single malformed record never takes the consumer down.
    """
    try:
        payload = json.loads(raw)
    except (json.JSONDecodeError, TypeError) as exc:
        logger.warning("Discarding non-JSON message: %s", exc)
        return None

    if not isinstance(payload, dict):
        logger.warning("Discarding message that is not a JSON object")
        return None

    required = ("bus_id", "route_id", "ts", "route_pos_pct")
    missing = [field for field in required if payload.get(field) is None]
    if missing:
        logger.warning("Discarding message missing fields %s", missing)
        return None

    try:
        parse_ts(payload["ts"])
    except ValueError as exc:
        logger.warning("Discarding message with invalid ts: %s", exc)
        return None

    return payload


class HeadwayProcessor:
    """Wires the pure :class:`HeadwayTracker` to Kafka in/out topics."""

    def __init__(
        self,
        settings: Settings,
        producer: AIOKafkaProducer,
        tracker: Optional[HeadwayTracker] = None,
    ) -> None:
        self.settings = settings
        self.producer = producer
        self.tracker = tracker or HeadwayTracker(
            scheduled_hw_sec=settings.scheduled_hw_sec,
            loop_length_m=settings.loop_length_m,
            bus_speed_mps=settings.bus_speed_mps,
            alert_cooldown_sec=settings.alert_cooldown_sec,
        )

    async def _send(self, topic: str, key: str, payload: Dict[str, Any]) -> None:
        """Produce a JSON payload keyed by route_id."""
        await self.producer.send_and_wait(
            topic,
            key=key.encode("utf-8"),
            value=json.dumps(payload).encode("utf-8"),
        )

    async def process(self, payload: Dict[str, Any]) -> HeadwayResult:
        """Process one position message, emitting headway + optional alert."""
        result = self.tracker.observe(
            bus_id=str(payload["bus_id"]),
            route_id=str(payload["route_id"]),
            ts=parse_ts(payload["ts"]),
            route_pos_pct=float(payload["route_pos_pct"]),
            speed_kmh=float(payload.get("speed_kmh") or 0.0),
            current_stop_id=payload.get("current_stop_id"),
            next_stop_id=payload.get("next_stop_id"),
            at_stop=bool(payload.get("at_stop")),
        )

        await self._send(
            self.settings.headway_topic,
            key=result.route_id,
            payload=result.headway_payload(),
        )

        if result.should_alert() and self.tracker.cooldown_allows(
            result.route_id, result.bus_id, result.ts
        ):
            alert_id = str(uuid.uuid4())
            alert = result.alert_payload(alert_id)
            # Log every emitted alert to stdout for debugging / observability.
            logger.warning("ALERT %s", json.dumps(alert))
            await self._send(
                self.settings.alerts_topic, key=result.route_id, payload=alert
            )

        return result


async def run() -> None:
    """Start the consumer/producer and process messages until shutdown."""
    settings = Settings()
    logger.info(
        "Starting headway detector input=%s headway=%s alerts=%s group=%s",
        settings.input_topic,
        settings.headway_topic,
        settings.alerts_topic,
        settings.consumer_group,
    )

    producer = AIOKafkaProducer(**settings.kafka_common(), acks="all")
    consumer = AIOKafkaConsumer(
        settings.input_topic,
        **settings.kafka_common(),
        group_id=settings.consumer_group,
        enable_auto_commit=False,
        auto_offset_reset="latest",
    )

    processor = HeadwayProcessor(settings, producer)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:  # pragma: no cover - non-POSIX platforms
            signal.signal(sig, lambda *_: stop_event.set())

    await producer.start()
    await consumer.start()
    logger.info("Kafka clients started")

    try:
        while not stop_event.is_set():
            try:
                batch = await asyncio.wait_for(
                    consumer.getmany(timeout_ms=1000), timeout=2.0
                )
            except asyncio.TimeoutError:
                continue

            for _tp, messages in batch.items():
                for message in messages:
                    payload = parse_position(message.value)
                    if payload is None:
                        continue
                    try:
                        await processor.process(payload)
                    except (KafkaError, ValueError, KeyError) as exc:
                        # Log and continue: do not commit a message we failed
                        # to process so it can be retried.
                        logger.error(
                            "Failed to process message at offset %s: %s",
                            message.offset,
                            exc,
                        )
                        continue

                # Commit only after the whole partition batch is processed,
                # giving at-least-once delivery.
                await consumer.commit()
    finally:
        logger.info("Shutting down: stopping consumer and flushing producer")
        await consumer.stop()
        await producer.flush()
        await producer.stop()
        logger.info("Shutdown complete")


def main() -> None:
    try:
        asyncio.run(run())
    except ConfigError as exc:
        logger.critical("Configuration error: %s", exc)
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
