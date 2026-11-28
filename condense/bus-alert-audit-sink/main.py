"""Entry point for the bus-alert-audit-sink connector.

Runs the Kafka audit consumer and the stdlib HTTP server concurrently in a
single asyncio event loop, and shuts both down cleanly on SIGTERM/SIGINT.
"""

from __future__ import annotations

import asyncio
import logging
import signal
import sys

from connector import AlertAuditConnector, AuditState, Config, ConfigError
from http_server import HttpServer

logger = logging.getLogger("bus_alert_audit_sink")


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )


async def run() -> None:
    config = Config.from_env()
    state = AuditState()
    connector = AlertAuditConnector(config, state)
    server = HttpServer("0.0.0.0", config.http_port, state)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:  # pragma: no cover - non-POSIX platforms
            signal.signal(sig, lambda *_: stop_event.set())

    await connector.start()
    await server.start()
    logger.info(
        "bus-alert-audit-sink started (alerts=%s metrics=%s http_port=%s)",
        config.alerts_topic,
        config.metrics_topic,
        config.http_port,
    )

    stop_task = asyncio.create_task(stop_event.wait(), name="stop-waiter")
    try:
        await asyncio.wait(
            {stop_task, connector.task}, return_when=asyncio.FIRST_COMPLETED
        )
    finally:
        stop_task.cancel()
        logger.info("shutting down bus-alert-audit-sink")
        await server.stop()
        await connector.stop()


def main() -> None:
    configure_logging()
    try:
        asyncio.run(run())
    except ConfigError as exc:
        logger.error("configuration error: %s", exc)
        raise SystemExit(2) from exc


if __name__ == "__main__":
    main()
