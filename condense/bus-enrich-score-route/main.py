"""``bus-enrich-score-route`` — a real-time Condense TRANSFORM connector.

Consumes bunching alerts, headway, cleaned bus positions, raw load and traffic
events from Kafka (aiokafka, SASL_PLAINTEXT + SCRAM-SHA-512) and produces:

  * ``ETA_TOPIC``            — per-route next-stop ETA (throttled)
  * ``METRICS_TOPIC``        — per-route headway / Osuna-Newell wait metrics (throttled)
  * ``ENRICHED_ALERTS_TOPIC``— scored + enriched bunching alerts

Delivery semantics: **at-least-once**. Offsets are committed only after a
message has been fully processed, so a crash can replay the last batch. All
state is in-memory and is lost on restart (see ``transform.py``).

The connector never writes back to ``ALERTS_TOPIC``.
"""

from __future__ import annotations

import asyncio
import json
import logging
import signal
import sys
from typing import Any, Optional

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from transform import Config, ConfigError, TransformState

LOG = logging.getLogger("bus-enrich-score-route")

HEARTBEAT_INTERVAL_SEC = 30.0


def _configure_logging() -> None:
    level = logging.getLevelName(logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s level=%(levelname)s logger=%(name)s msg=%(message)s",
        stream=sys.stdout,
    )


class BusEnrichScoreRouteApp:
    """Owns the Kafka consumer/producer and drives :class:`TransformState`."""

    def __init__(self, config: Config) -> None:
        self.config = config
        self.state = TransformState(config)
        self._stop = asyncio.Event()
        self._consumer: Optional[AIOKafkaConsumer] = None
        self._producer: Optional[AIOKafkaProducer] = None
        self._heartbeat_task: Optional[asyncio.Task] = None

    # -- lifecycle -------------------------------------------------------- #
    def request_stop(self) -> None:
        """Signal the run loop to shut down gracefully (SIGTERM/SIGINT)."""
        LOG.info("shutdown requested")
        self._stop.set()

    def _kafka_common(self) -> dict:
        return {
            "bootstrap_servers": self.config.kafka_broker_url,
            "security_protocol": self.config.security_protocol,
            "sasl_mechanism": self.config.sasl_mechanism,
            "sasl_plain_username": self.config.sasl_username,
            "sasl_plain_password": self.config.sasl_password,
        }

    async def _start(self) -> None:
        self._consumer = AIOKafkaConsumer(
            *self.config.input_topics,
            group_id=self.config.consumer_group,
            enable_auto_commit=False,
            auto_offset_reset="latest",
            **self._kafka_common(),
        )
        self._producer = AIOKafkaProducer(**self._kafka_common())
        await self._consumer.start()
        await self._producer.start()
        LOG.info(
            "started consumer_group=%s topics=%s",
            self.config.consumer_group,
            ",".join(self.config.input_topics),
        )

    async def _shutdown(self) -> None:
        if self._heartbeat_task is not None:
            self._heartbeat_task.cancel()
            try:
                await self._heartbeat_task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001 - best effort
                pass
            self._heartbeat_task = None
        if self._consumer is not None:
            try:
                await self._consumer.stop()
            except Exception:  # noqa: BLE001 - best effort during shutdown
                LOG.exception("error stopping consumer")
            self._consumer = None
        if self._producer is not None:
            try:
                await self._producer.stop()
            except Exception:  # noqa: BLE001 - best effort during shutdown
                LOG.exception("error stopping producer")
            self._producer = None
        LOG.info("shutdown complete")

    async def _heartbeat(self) -> None:
        while True:
            await asyncio.sleep(HEARTBEAT_INTERVAL_SEC)
            LOG.info(
                "heartbeat routes=%d buses=%d",
                len(self.state.active_buses_by_route),
                len(self.state.load_by_bus),
            )

    async def run(self) -> None:
        await self._start()
        self._heartbeat_task = asyncio.create_task(self._heartbeat())
        try:
            while not self._stop.is_set():
                try:
                    msg = await asyncio.wait_for(self._consumer.getone(), timeout=1.0)
                except asyncio.TimeoutError:
                    continue
                await self._process(msg)
                await self._consumer.commit()
        finally:
            await self._shutdown()

    # -- message handling ------------------------------------------------- #
    async def _process(self, msg: Any) -> None:
        try:
            payload = json.loads(msg.value.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            LOG.warning("dropping non-JSON message topic=%s offset=%s", msg.topic, msg.offset)
            return
        if not isinstance(payload, dict):
            LOG.warning("dropping non-object message topic=%s offset=%s", msg.topic, msg.offset)
            return

        try:
            if msg.topic == self.config.load_topic:
                self.state.handle_load(payload)
            elif msg.topic == self.config.traffic_topic:
                self.state.handle_traffic(payload)
            elif msg.topic == self.config.positions_topic:
                record = self.state.handle_positions(payload)
                if record is not None:
                    await self._produce(self.config.eta_topic, record["route_id"], record)
            elif msg.topic == self.config.headway_topic:
                record = self.state.handle_headway(payload)
                if record is not None:
                    await self._produce(self.config.metrics_topic, record["route_id"], record)
            elif msg.topic == self.config.alerts_topic:
                record = self.state.handle_alerts(payload)
                if record is not None:
                    await self._produce(self.config.enriched_alerts_topic, record["route_id"], record)
            else:
                LOG.debug("ignoring message on unsubscribed topic=%s", msg.topic)
        except Exception:  # noqa: BLE001 - one bad message must not kill the loop
            LOG.exception("failed to process message topic=%s offset=%s", msg.topic, msg.offset)

    async def _produce(self, topic: str, key: Any, payload: dict) -> None:
        await self._producer.send_and_wait(
            topic,
            key=str(key).encode("utf-8"),
            value=json.dumps(payload, default=str).encode("utf-8"),
        )


def main() -> int:
    _configure_logging()
    try:
        config = Config.from_env()
    except ConfigError as exc:
        LOG.error("configuration error: %s", exc)
        return 2

    app = BusEnrichScoreRouteApp(config)
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, app.request_stop)
        except NotImplementedError:  # pragma: no cover - non-POSIX platforms
            signal.signal(sig, lambda *_: app.request_stop())
    try:
        loop.run_until_complete(app.run())
    except KeyboardInterrupt:  # pragma: no cover
        pass
    finally:
        loop.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
