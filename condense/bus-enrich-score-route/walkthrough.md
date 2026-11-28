# Walkthrough — bus-enrich-score-route

A real-time **Condense TRANSFORM** connector in Python (`aiokafka`,
SASL_PLAINTEXT + SCRAM-SHA-512) that scores bunching alerts, publishes
per-route next-stop ETAs and headway metrics, and enriches alerts.

## Files

| File | Purpose |
|------|---------|
| `transform.py` | Pure, Kafka-free logic: `Config`, `TransformState`, Osuna-Newell helpers, geometry helpers. Fully unit-testable. |
| `main.py` | Kafka wiring: consumer on 5 input topics, producer for 3 output topics, graceful shutdown, heartbeat. |
| `test_transform.py` | Unit tests (no broker required). |
| `env_variables.json` | Env schema (registered on Condense). |
| `.env.example` | Local env template. |
| `requirements.txt` | `aiokafka` + `pytest`. |
| `Dockerfile` | Container image (non-root, `python main.py`). |
| `README.md` | Full documentation. |

## Data flow

```
LOAD_TOPIC      ──► load_by_bus[bus_id] = load_pct
TRAFFIC_TOPIC   ──► traffic_delay_by_route[route_id] = delay_sec
POSITIONS_TOPIC ──► active_buses_by_route + ETA_TOPIC   (throttled per route)
HEADWAY_TOPIC   ──► headway_by_route_bus + METRICS_TOPIC (throttled per route)
ALERTS_TOPIC    ──► ENRICHED_ALERTS_TOPIC (skip guard, scoring, hold, wait reduction)
```

## Key formulas

* Next stop: `stop_len = LOOP_LENGTH_M / 8`,
  `dist_to_next = stop_len - ((route_pos_pct/100 * LOOP_LENGTH_M) % stop_len)`
* ETA: `round(dist_to_next / max(speed_kmh/3.6, MIN_SPEED_MPS))`
* Osuna-Newell average wait: `(avg_hw/2) * (1 + cv²)`
* Wait reduction: `round(max(0, (1 - (avg_hw/2) / before) * 100))`
* `hold_sec` (heuristic): `int(max(60, min(240, 0.5 * (scheduled_hw - actual_hw))))`
* `severity_score` (heuristic, 0..100): headway deficit ≤40 + worst load ≤30 +
  traffic delay ≤30 (saturating at 300 s)

## Caveats

* **All state is in-memory** — lost on restart; the first messages after a
  restart see a cold cache.
* **Osuna-Newell assumes random passenger arrivals** (Poisson arrivals).
* Delivery is **at-least-once** (offsets committed after processing).
* The connector never produces back to `ALERTS_TOPIC`.

## Run

```bash
pip install -r requirements.txt
cp .env.example .env   # fill in broker + credentials
set -a && . ./.env && set +a
python main.py
```

## Test

```bash
pytest test_transform.py -v
```

## Spec reconciliation (headway + alert severity)

`handle_headway` and `handle_alerts` were reconciled against the connector
spec; both already matched it, so only the test expectations were corrected:

* **Headway** — emission is *not* gated on `bunched`; a non-bunched update
  still updates state and is eligible to emit, subject only to the per-route
  `EMIT_INTERVAL_SEC` throttle. `test_headway_metrics_emitted` now advances the
  fake clock past the throttle window before asserting the aggregated metrics.
* **Alert severity** — `severity_score` maps to `CRITICAL` (≥75), `HIGH` (≥50),
  else `WARN`. `test_alert_severity_thresholds` was corrected: the 20-point case
  is `WARN`, and a genuine 50-point case (headway deficit 20 + full load 30)
  asserts `HIGH`.
* **Skip guard** — `handle_alerts` drops any message with `enriched: true` or a
  `severity_score`; alerts are only ever produced to `ENRICHED_ALERTS_TOPIC`,
  never back to `ALERTS_TOPIC`.
