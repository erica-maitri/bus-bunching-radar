# Walkthrough — bus-alert-audit-sink

A short tour of how the connector is put together and how to verify it.

## Layout

```
bus-alert-audit-sink/
├── connector.py        # Kafka consumer, audit writer, in-memory state
├── http_server.py      # stdlib asyncio HTTP server (/health, /history, /summary)
├── main.py             # entry point: runs both in one event loop + signal handling
├── test_connector.py   # hermetic pytest suite (33 tests)
├── requirements.txt    # aiokafka==0.15.0
├── requirements-dev.txt
├── wheels/             # vendored wheels (aiokafka, typing_extensions)
├── Dockerfile          # python:3.11-slim, installs from local wheels
├── env_variables.json  # Condense env schema
├── .env.example
├── README.md
└── .gitignore
```

## Data flow

```
Kafka (alerts + metrics topics)
        │  single AIOKafkaConsumer, group = CONSUMER_GROUP
        ▼
AlertAuditConnector.process_message(topic, raw_value)
        │
        ├─ alerts  → build_audit_record() → AuditWriter.append()  (JSONL on disk)
        │                                  → AuditState.add_alert() (deque, maxlen=200)
        │                                  → structured stdout log line
        └─ metrics → AuditState.update_route_metrics() (latest per route_id)

AuditState ──► HttpServer.route() ──► GET /health | /history | /summary
```

## Key design points

* **Single event loop.** The consumer task and the HTTP server share one
  `asyncio` loop. `AuditState` guards its `deque`/`dict`/`Counter` with an
  `asyncio.Lock`, so HTTP reads get a consistent snapshot.
* **Bounded memory.** `deque(maxlen=200)` evicts the oldest alert automatically;
  route metrics are a plain dict keyed by `route_id` (latest value wins).
* **Resilient decoding.** `_decode()` rejects `None`, non-UTF-8 bytes, non-string
  payloads, invalid JSON and non-object JSON — each is logged and skipped.
* **Non-blocking disk I/O.** JSONL appends run via `asyncio.to_thread`, guarded
  by a `threading.Lock` inside `AuditWriter`.
* **Clean lifecycle.** `main.run()` installs `SIGTERM`/`SIGINT` handlers, waits
  for either the stop signal or the consumer task, then stops the HTTP server,
  the consumer and the audit file.
* **Offline image build.** The Dockerfile copies `wheels/` into the image and
  installs with `pip install --no-index --find-links=/wheels aiokafka==0.15.0`,
  so the build needs no PyPI access.

## Verify it

```bash
pip install -r requirements-dev.txt
pytest test_connector.py -v
```

Expected: **33 passed**. The suite fakes the aiokafka consumer and the HTTP
streams, so it needs no broker and no network.

## Run it

```bash
export KAFKA_BROKER_URL=broker:9092
export KAFKA_SASL_USERNAME=user
export KAFKA_SASL_PASSWORD=secret
python main.py
curl localhost:8080/health
curl localhost:8080/summary
```
