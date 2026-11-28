# bus-enrich-score-route

A real-time **Condense TRANSFORM** connector (Python + `aiokafka`) that scores
bunching alerts, publishes per-route next-stop ETAs and headway metrics, and
enriches alerts with load, traffic and Osuna-Newell wait-reduction estimates.

Kafka security: **SASL_PLAINTEXT + SCRAM-SHA-512** (all connection settings come
from environment variables — nothing is hardcoded).

---

## Topics

| Direction | Env var | Default | Purpose |
|-----------|---------|---------|---------|
| in  | `ALERTS_TOPIC` | `zuban-kesari_bunching_alerts` | raw bunching alerts |
| in  | `HEADWAY_TOPIC` | `zuban-kesari_headway` | headway observations |
| in  | `POSITIONS_TOPIC` | `zuban-kesari_positions_clean` | cleaned bus positions |
| in  | `LOAD_TOPIC` | `zuban-kesari_load_raw` | raw bus load |
| in  | `TRAFFIC_TOPIC` | `zuban-kesari_traffic_events` | traffic delay events |
| out | `ETA_TOPIC` | `zuban-kesari_eta_display` | next-stop ETA per route |
| out | `METRICS_TOPIC` | `zuban-kesari_metrics` | headway / wait metrics per route |
| out | `ENRICHED_ALERTS_TOPIC` | `zuban-kesari_alerts_enriched` | scored enriched alerts |

The connector **never** produces back to `ALERTS_TOPIC`.

---

## Logic

### 1. Load (`LOAD_TOPIC`)
Caches `load_pct` per `bus_id`. If `load_pct` is absent it is derived:
`load_pct = round(passengers / max(1, capacity) * 100, 1)`.

### 2. Traffic (`TRAFFIC_TOPIC`)
Caches the active `delay_sec` per `route_id`. If `delay_sec` is absent but
`delay_factor` is present, it is converted with
`delay_sec = max(0, delay_factor - 1) * 300`. Messages with `active: false` are
ignored.

### 3. Positions → ETA (`POSITIONS_TOPIC` → `ETA_TOPIC`)
Tracks active buses per route. With 8 equally spaced stops
(`stop_len = LOOP_LENGTH_M / 8`):

```
dist_along   = (route_pos_pct / 100) * LOOP_LENGTH_M
dist_to_next = stop_len - (dist_along % stop_len)
eta_sec      = round(dist_to_next / max(speed_kmh / 3.6, MIN_SPEED_MPS))
```

Emits (key = `route_id`, throttled to one message per `EMIT_INTERVAL_SEC` per route):

```json
{"route_id": "...", "stop_id": "R1-S2", "bus_id": "...", "ts": 0,
 "eta_sec": 100, "load_pct": 55.0, "bunched": false}
```

### 4. Headway → metrics (`HEADWAY_TOPIC` → `METRICS_TOPIC`)
Stores the latest `actual_hw_sec` and `bunched` flag per `(route_id, bus_id)`,
then computes route `avg_hw`, `cv = std / avg`, `bunched_pairs` and the
Osuna-Newell average wait `avg_wait_sec = round((avg_hw / 2) * (1 + cv²))`.
Emits (key = `route_id`, throttled per `EMIT_INTERVAL_SEC`):

```json
{"route_id": "...", "ts": 0, "active_buses": 2, "avg_headway_sec": 600.0,
 "headway_cv": 0.5, "bunched_pairs": 1, "avg_wait_sec": 375}
```

### 5. Alerts → enriched alerts (`ALERTS_TOPIC` → `ENRICHED_ALERTS_TOPIC`)
* **Skip guard (safety net):** any message with `enriched: true` or a
  `severity_score` field is dropped, so the connector can never loop on its own
  output.
* Preserves `alert_id`, joins lead/trailing `load_pct` and the active traffic
  `delay_sec`.
* `severity_score` (0..100) is a heuristic blend: headway deficit vs schedule
  (≤40 pts) + worst bus load (≤30 pts) + traffic delay (≤30 pts, saturating at
  300 s). `severity` = `CRITICAL` ≥ 75, `HIGH` ≥ 50, else `WARN`.
* `hold_sec` is a **heuristic** hold recommendation:
  `int(max(60, min(240, 0.5 * (scheduled_hw_sec - actual_hw_sec))))`.
* `est_wait_reduction_pct` is computed **strictly via Osuna-Newell** for the
  route: `before = (avg_hw/2)*(1+cv²)`, `after = avg_hw/2`,
  `pct = round(max(0, (1 - after/before) * 100))` (0 when `before <= 0`).
* Builds `recommended_action`, sets `enriched: true`, produces with key =
  `route_id`.

---

## Important caveats

* **All state is in-memory.** Load, traffic delay, active buses, headway history
  and throttle timestamps are lost on every restart / pod reschedule. The first
  messages after a restart are processed against a cold cache. Nothing is
  persisted to disk (the container filesystem is treated as ephemeral).
* **The Osuna-Newell wait math assumes random passenger arrivals** (Poisson
  arrivals, exponentially distributed waits). It is an approximation of average
  passenger wait, not a schedule-based prediction.
* `hold_sec` and `severity_score` are heuristics, not optimised values.
* Delivery semantics are **at-least-once**: offsets are committed only after a
  message is fully processed, so a crash may replay the last batch.

---

## Configuration

All configuration is via environment variables (see `env_variables.json` and
`.env.example`). Required: `KAFKA_BROKER_URL`, `KAFKA_SASL_USERNAME`,
`KAFKA_SASL_PASSWORD`. The app fails fast with a clear error if any required
variable is missing.

---

## Run locally

```bash
pip install -r requirements.txt
cp .env.example .env        # then fill in broker + credentials
set -a && . ./.env && set +a
python main.py
```

## Run with Docker

```bash
docker build -t bus-enrich-score-route .
docker run --rm --env-file .env bus-enrich-score-route
```

## Tests

Unit tests need no broker (pure logic + fakes for the Kafka routing):

```bash
pytest test_transform.py -v
```

---

## Runtime behaviour

* **Startup:** validates every required env var and fails fast on error.
* **Shutdown:** handles `SIGTERM`/`SIGINT`, stops consuming, flushes and closes
  the consumer and producer before exit.
* **Concurrency:** a single asyncio event loop; the transform state is only
  touched from the consume loop, so no locking is required.
* **Liveness:** a heartbeat is logged every 30 s (`heartbeat routes=… buses=…`).
  Kubernetes probes are configured by the platform, not by this repo.
