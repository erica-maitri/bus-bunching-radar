"""Minimal stdlib-only asyncio HTTP server for the audit connector.

Exposes three read-only endpoints backed by :class:`connector.AuditState`:

* ``GET /health``  - liveness/readiness probe
* ``GET /history`` - the most recent alerts held in memory
* ``GET /summary`` - total alert counts by severity plus latest route KPIs

The server runs in the same asyncio event loop as the Kafka consumer.
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, Dict, Optional, Tuple

logger = logging.getLogger("bus_alert_audit_sink.http")

STATUS_TEXT = {
    200: "OK",
    400: "Bad Request",
    404: "Not Found",
    405: "Method Not Allowed",
    500: "Internal Server Error",
}

_READ_TIMEOUT = 10.0


class HttpServer:
    """A tiny HTTP/1.1 server built on ``asyncio.start_server``."""

    def __init__(self, host: str, port: int, state: Any) -> None:
        self._host = host
        self._port = port
        self._state = state
        self._server: Optional[asyncio.AbstractServer] = None

    @property
    def port(self) -> int:
        return self._port

    @property
    def sockets(self):
        return self._server.sockets if self._server is not None else ()

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._handle_client, self._host, self._port
        )

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def route(self, method: str, path: str) -> Tuple[int, Dict[str, Any]]:
        """Resolve a request to a ``(status, payload)`` pair."""
        if method != "GET":
            return 405, {"error": "method not allowed"}
        if path == "/health":
            return 200, await self._health()
        if path == "/history":
            return 200, await self._history()
        if path == "/summary":
            return 200, await self._summary()
        return 404, {"error": "not found"}

    async def _health(self) -> Dict[str, Any]:
        return {"status": "ok", "service": "bus-alert-audit-sink"}

    async def _history(self) -> Dict[str, Any]:
        alerts = await self._state.history()
        return {"count": len(alerts), "alerts": alerts}

    async def _summary(self) -> Dict[str, Any]:
        return await self._state.summary()

    async def _handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            request_line = await asyncio.wait_for(reader.readline(), timeout=_READ_TIMEOUT)
            if not request_line:
                return
            parts = request_line.decode("latin-1").split()
            if len(parts) < 2:
                await self._write_response(writer, 400, {"error": "bad request"})
                return
            method, target = parts[0], parts[1]
            path = target.split("?", 1)[0]

            # Drain the remaining request headers.
            while True:
                line = await asyncio.wait_for(reader.readline(), timeout=_READ_TIMEOUT)
                if line in (b"\r\n", b"\n", b""):
                    break

            status, payload = await self.route(method, path)
            await self._write_response(writer, status, payload)
        except asyncio.TimeoutError:
            logger.warning("http request timed out")
        except Exception:  # pragma: no cover - defensive
            logger.exception("error handling http request")
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:  # pragma: no cover - defensive
                pass

    async def _write_response(
        self, writer: asyncio.StreamWriter, status: int, payload: Dict[str, Any]
    ) -> None:
        body = json.dumps(payload, default=str).encode("utf-8")
        reason = STATUS_TEXT.get(status, "OK")
        head = (
            f"HTTP/1.1 {status} {reason}\r\n"
            f"Content-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\n"
            f"Connection: close\r\n"
            f"\r\n"
        ).encode("latin-1")
        writer.write(head + body)
        await writer.drain()
