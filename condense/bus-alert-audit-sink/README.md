# bus-alert-audit-sink

A Condense **OUTPUT connector** that consumes enriched bus alerts and route
metrics from Kafka, writes a durable JSONL audit trail, and exposes the
in-memory state over a tiny stdlib HTTP API.

Built with **only** `aiokafka==0.15.0` and the Python standard library.

## What it does

* Subscribes to **two topics** (`ALERTS_TOPIC` and `METRICS_TOPIC`) in a single
  consumer group.
* For every enriched alert:
  * appends a JSONL audit record to `AUDIT_LOG_PATH` with exactly
    `alert_id`, `route_id`, `severity`, `severity_score`,
    `recommended_action`, `hold_sec`, `est_wait_reduction_pct`, `received_utc`;
  * keeps the latest **200** alerts in an in-memory `deque` (oldest evicted);
  * logs a structured one-line summary to stdout.
* For every metrics message: keeps the latest value per `route_id` in memory.
* Malformed / non-JSON messages are logged and skipped — the consumer never
  crashes on bad input.
* Runs a stdlib-only asyncio HTTP server **concurrently** with the consumer in
  the same event loop.

## Kafka connection

`SASL_PLAINTEXT` with `SCRAM-SHA-512` by default. All connection settings come
from environment variables — no brokers, credentials or topics are hardcoded.

Offsets are committed automatically (`enable_auto_commit=True`), so delivery is
**at-least-once**: an alert may be re-processed after a crash, but is never
silently dropped.

## HTTP API

| Method | Path       | Description                                            |
|--------|------------|--------------------------------------------------------|
| GET    | `/health`  | Liveness/readiness probe (200)                         |
| GET    | `/history` | Latest alerts held in memory (`{count, alerts}`)       |
| GET    | `/summary` | Total counts by severity + latest route KPIs           |

## Environment variables

See `env_variables.json` (Condense schema) and `.env.example`.

| Variable                 | Required | Default                        |
|--------------------------|----------|--------------------------------|
| `KAFKA_BROKER_URL`       | yes      | —                              |
| `KAFKA_SECURITY_PROTOCOL`| no       | `SASL_PLAINTEXT`               |
| `KAFKA_SASL_MECHANISM`   | no       | `SCRAM-SHA-512`                |
| `KAFKA_SASL_USERNAME`    | yes      | —                              |
| `KAFKA_SASL_PASSWORD`    | yes      | —                              |
| `CONSUMER_GROUP`         | no       | `zuban-kesari_app5_audit`      |
| `ALERTS_TOPIC`           | no       | `zuban-kesari_alerts_enriched` |
| `METRICS_TOPIC`          | no       | `zuban-kesari_metrics`         |
| `AUDIT_LOG_PATH`         | no       | `/tmp/alert_audit.jsonl`       |
| `HTTP_PORT`              | no       | `8080`                         |

## Run locally

```bash
pip install -r requirements.txt
export KAFKA_BROKER_URL=broker:9092
export KAFKA_SASL_USERNAME=user
export KAFKA_SASL_PASSWORD=secret
python main.py
```

## Run with Docker

```bash
docker build -t bus-alert-audit-sink .
docker run --rm -p 8080:8080 \
  -e KAFKA_BROKER_URL=broker:9092 \
  -e KAFKA_SASL_USERNAME=user \
  -e KAFKA_SASL_PASSWORD=secret \
  bus-alert-audit-sink
```

## Tests

Hermetic unit tests — no broker, no network:

```bash
pip install -r requirements-dev.txt
pytest test_connector.py -v
```

## Operational notes

* **Startup** validates all required env vars and fails fast with a clear error.
* **Shutdown** handles `SIGTERM`/`SIGINT`, stops the consumer, closes the HTTP
  server and flushes/closes the audit file.
* **State** is mutated only from the single asyncio event loop and guarded by an
  `asyncio.Lock`, so HTTP reads always see a consistent snapshot.
* The audit file lives on ephemeral container storage (`/tmp` by default) —
  point `AUDIT_LOG_PATH` at a mounted volume if the trail must survive restarts.
