# bus-telemetry-simulator

A **Condense INPUT connector** that simulates a small Bengaluru bus fleet and
streams GPS, passenger-load and traffic-event telemetry into Kafka.

It is a *simulator*, not a real feed: it generates deterministic, realistic
telemetry so downstream Condense pipelines (dedup, enrichment, alerting) can be
developed and load-tested without a live fleet.

## What it simulates

| Item | Value |
| --- | --- |
| Routes | 2 circular routes, `R1` and `R2` |
| Loop length | 8000 m each |
| Stops | 8 per route (`R1-S1`..`R1-S8`, `R2-S1`..`R2-S8`) |
| Buses | 8 total, 4 per route |
| Base speed | 24 km/h |
| Bus capacity | 60 passengers |

Starting positions:

- **R1** — `B11` @ 5800 m, `B12` @ 3800 m, `B13` @ 1800 m, `B14` @ 7800 m
- **R2** — `B21` @ 0 m, `B22` @ 2000 m, `B23` @ 4000 m, `B24` @ 6000 m

Stop coordinates are linearly interpolated between the documented first and last
stop of each route:

- `R1-S1` (12.9716, 77.5946) → `R1-S8` (12.9685, 77.5990)
- `R2-S1` (12.9660, 77.5810) → `R2-S8` (12.9635, 77.6010)

## Topics and message schemas

Every `TICK_SEC` (default 2 s) the simulator emits one GPS message and one load
message per bus. All timestamps are ISO-8601 UTC with millisecond precision
(`2026-11-28T21:08:05.403Z`).

### `GPS_TOPIC` — key = `bus_id`

```json
{
  "bus_id": "B11",
  "route_id": "R1",
  "ts": "2026-11-28T21:08:05.403Z",
  "seq": 1764364085,
  "lat": 12.9701,
  "lon": 77.5962,
  "speed_kmh": 24.0,
  "position_m": 5800.0,
  "stop_id": "R1-S6"
}
```

### `LOAD_TOPIC` — key = `bus_id`

```json
{
  "bus_id": "B11",
  "route_id": "R1",
  "ts": "2026-11-28T21:08:05.403Z",
  "seq": 1764364086,
  "passengers": 27,
  "capacity": 60
}
```

### `TRAFFIC_TOPIC` — key = `route_id`

Emitted **once**, when the injected jam activates:

```json
{
  "event_id": "TE-JAM-R1S3",
  "route_id": "R1",
  "stop_id": "R1-S3",
  "ts": "2026-11-28T21:08:25.403Z",
  "seq": 1764364101,
  "delay_sec": 180,
  "severity": "HIGH",
  "active": true
}
```

## Sequence counter and deduplication

`seq` is seeded from `int(time.time())` at process start and incremented for
every message. Because the seed is wall-clock based, a restart never re-issues a
sequence number that a previous run already used — so a downstream dedup stage
keyed on `(bus_id, seq)` will not drop fresh data after a redeploy.

## Traffic-jam injection

Set `INJECT_JAM=true` to enable. Once `elapsed >= JAM_AFTER_SEC`:

1. A single `TE-JAM-R1S3` event is published to `TRAFFIC_TOPIC`.
2. `B13` is throttled to **2.2 km/h** while its position is between **1900 m and
   2700 m**, and its passenger count climbs by one per tick (it is stuck at a
   stop, so it keeps boarding).
3. `B14` is accelerated to **46 km/h**, so it closes on the stalled `B13` and
   bunching forms in roughly 2–3 minutes.

## Configuration

All configuration is environment-driven (see `env_variables.json` / `.env.example`).

| Variable | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `KAFKA_BROKER_URL` | text | yes | — | Kafka bootstrap broker address |
| `KAFKA_SECURITY_PROTOCOL` | text | no | `SASL_PLAINTEXT` | Kafka security protocol |
| `KAFKA_SASL_MECHANISM` | text | no | `SCRAM-SHA-512` | Kafka SASL mechanism |
| `KAFKA_SASL_USERNAME` | text | yes | — | Kafka SASL username |
| `KAFKA_SASL_PASSWORD` | secret | yes | — | Kafka SASL password |
| `GPS_TOPIC` | text | no | `zuban-kesari_gps_raw` | GPS telemetry topic |
| `LOAD_TOPIC` | text | no | `zuban-kesari_load_raw` | Passenger load topic |
| `TRAFFIC_TOPIC` | text | no | `zuban-kesari_traffic_events` | Traffic events topic |
| `TICK_SEC` | text | no | `2` | Emit interval in seconds |
| `INJECT_JAM` | text | no | `false` | Enable traffic jam injection |
| `JAM_AFTER_SEC` | text | no | `20` | Seconds before jam starts |

`LOG_LEVEL` (optional, default `INFO`) controls log verbosity.

The connector **fails fast** at startup with a clear error if any required
variable is missing or if `TICK_SEC` / `JAM_AFTER_SEC` are not valid numbers.

## Delivery semantics

The producer runs with `acks=all` and `enable_idempotence=True`, giving
**at-least-once** delivery with broker-side duplicate suppression per producer
session. Combined with the wall-clock-seeded `seq`, consumers can achieve
effectively-once processing by deduplicating on `(bus_id, seq)`.

## Running locally

```bash
python -m venv .venv
.venv/bin/pip install -r requirements.txt

export KAFKA_BROKER_URL=broker:9092
export KAFKA_SASL_USERNAME=svc-user
export KAFKA_SASL_PASSWORD=secret
export INJECT_JAM=true

.venv/bin/python main.py
```

## Running with Docker

```bash
docker build -t bus-telemetry-simulator .
docker run --rm \
  -e KAFKA_BROKER_URL=broker:9092 \
  -e KAFKA_SASL_USERNAME=svc-user \
  -e KAFKA_SASL_PASSWORD=secret \
  -e INJECT_JAM=true \
  bus-telemetry-simulator
```

The container runs as a non-root user and handles `SIGTERM` by stopping the tick
loop and flushing/closing the Kafka producer before exit.

## Tests

```bash
.venv/bin/python -m pytest test_main.py -v
```

The suite is hermetic — Kafka, the wall clock and randomness are all mocked or
injected, so no broker is required.
