# bus-headway-detector

A Condense custom transform (Python 3.11, asyncio) that consumes cleaned bus
position events from Kafka, computes the **actual headway** between buses on a
route, and emits headway metrics plus **bunching / large-gap alerts**.

## What it does

For every inbound position message it:

1. Updates in-memory per-route state (see *State* below).
2. Orders all buses on the route by distance along the loop.
3. Computes, for the current bus:
   - `actual_hw_sec` — time gap (seconds) to the bus immediately ahead
     (`lead_bus_id`).
   - `gap_ahead_sec` — time gap (seconds) between the lead bus and the bus
     ahead of it (`next_ahead_bus_id`).
   - `hw_ratio = round(actual_hw_sec / SCHEDULED_HW_SEC, 2)`.
4. Produces a headway record to `HEADWAY_TOPIC` (key = `route_id`).
5. When `hw_ratio < 0.40` **or** `gap_ahead_sec > 1.6 * SCHEDULED_HW_SEC`,
   produces an alert to `ALERTS_TOPIC` (key = `route_id`), subject to a
   per-`(route_id, bus_id)` cooldown of `ALERT_COOLDOWN_SEC`. Every emitted
   alert is also logged to stdout.

### Distance model

Distances are derived purely from `route_pos_pct`; lat/lon is **not** projected
onto the route geometry:

```
dist_m = (float(route_pos_pct) / 100.0) * LOOP_LENGTH_M
```

The route is treated as a closed loop, so all differences use modulo:
`(a - b) % LOOP_LENGTH_M`.

### `actual_hw_sec` definition

```
actual_hw_sec =
    ts - last_stop_arrival_ts      if at_stop AND a *different* bus was the
                                   last recorded arrival at current_stop_id
    ((lead_dist - bus_dist) % LOOP_LENGTH_M) / BUS_SPEED_MPS   otherwise
```

The stop-arrival branch is the more accurate measurement (fixed physical
point); the distance branch is the fallback when no comparable arrival exists.

### `gap_ahead_sec` definition

```
gap_ahead_sec = ((next_ahead_dist - lead_dist) % LOOP_LENGTH_M) / BUS_SPEED_MPS
```

`null` when the route has no third bus to measure against. A large value
indicates a service hole opening up ahead of the lead bus.

## Message contracts

**Input** — `INPUT_TOPIC`:

```json
{
  "bus_id": "B1", "route_id": "R1", "ts": 1730000000.0,
  "lat": 12.9, "lon": 77.6, "speed_kmh": 24.0, "route_pos_pct": 10.0,
  "current_stop_id": "S1", "next_stop_id": "S2", "at_stop": true
}
```

`ts` accepts **either** an ISO-8601 UTC string (e.g. `"2026-11-28T10:00:05Z"`,
as produced by App 1) **or** an epoch number in seconds or milliseconds.
Output `ts` is **always** an ISO-8601 UTC string.

**Output** — `HEADWAY_TOPIC` (key = `route_id`):

```json
{
  "route_id": "R1", "stop_id": "S1", "bus_id": "B1", "lead_bus_id": "B2",
  "ts": "2024-10-27T03:33:20Z", "scheduled_hw_sec": 300.0, "actual_hw_sec": 90.0,
  "hw_ratio": 0.3, "gap_ahead_sec": 120.0, "bunched": true
}
```

**Output** — `ALERTS_TOPIC` (key = `route_id`):

```json
{
  "alert_id": "uuid4", "route_id": "R1", "ts": "2024-10-27T03:33:20Z",
  "trailing_bus_id": "B1", "lead_bus_id": "B2", "stop_id": "S1",
  "next_stop_id": "S2", "actual_hw_sec": 90.0, "scheduled_hw_sec": 300.0,
  "hw_ratio": 0.3, "gap_ahead_sec": 120.0
}
```

## Delivery semantics

**At-least-once.** Offsets are committed manually (`enable_auto_commit=False`)
only *after* the headway (and any alert) records for a partition batch have
been produced with `acks=all`. A crash between produce and commit can therefore
duplicate a record; consumers should key on `(route_id, bus_id, ts)` or
`alert_id` if they need deduplication.

## State

All state is **in memory** and is **lost on restart** — the detector re-learns
bus positions from the next messages. There is no local disk dependency, so the
container is safe to reschedule freely.

## Configuration

All configuration is injected via environment variables. See
`env_variables.json` for the full schema and `.env.example` for a template.

| Variable | Default | Purpose |
| --- | --- | --- |
| `KAFKA_BROKER_URL` | — (required) | Broker address |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_PLAINTEXT` | Security protocol |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-512` | SASL mechanism |
| `KAFKA_SASL_USERNAME` | — (required) | SASL username |
| `KAFKA_SASL_PASSWORD` | — (required) | SASL password |
| `CONSUMER_GROUP` | `zuban-kesari_app2_headway` | Consumer group |
| `INPUT_TOPIC` | `zuban-kesari_positions_clean` | Input topic |
| `HEADWAY_TOPIC` | `zuban-kesari_headway` | Headway output |
| `ALERTS_TOPIC` | `zuban-kesari_bunching_alerts` | Alerts output |
| `SCHEDULED_HW_SEC` | `300` | Scheduled headway (s) |
| `LOOP_LENGTH_M` | `8000` | Loop length (m) |
| `BUS_SPEED_MPS` | `6.667` | Assumed speed (m/s) |
| `ALERT_COOLDOWN_SEC` | `90` | Alert cooldown (s) |

Startup validates all required variables and fails fast with a clear error if
any are missing or invalid.

## Running

```bash
pip install -r requirements.txt
cp .env.example .env      # then fill in the required values
set -a && . ./.env && set +a
python app.py
```

Or with Docker:

```bash
docker build -t bus-headway-detector .
docker run --rm --env-file .env bus-headway-detector
```

## Tests

```bash
pytest test_headway_logic.py -v
```

Tests cover the distance/headway math (including loop wraparound), the
stop-arrival delta branch, lead/next-ahead selection, `hw_ratio` rounding,
`bunched` boundary behaviour, alert conditions and cooldown, multi-route
isolation, message parsing, and env-var validation. All Kafka I/O is mocked.
