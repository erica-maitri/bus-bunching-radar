# Walkthrough — bus-telemetry-simulator

## What was built

A Python **Condense INPUT connector** that simulates 8 buses on 2 circular
Bengaluru routes and publishes GPS, passenger-load and traffic-event telemetry
to Kafka using `aiokafka==0.15.0` over `SASL_PLAINTEXT` + `SCRAM-SHA-512`.

## Files

| File | Purpose |
| --- | --- |
| `main.py` | Connector: config, route/bus model, simulator, Kafka producer, entrypoint |
| `test_main.py` | 59 hermetic pytest cases (no broker required) |
| `requirements.txt` | `aiokafka==0.15.0` |
| `Dockerfile` | `python:3.11-slim`, non-root user, exec-form `CMD` for SIGTERM |
| `env_variables.json` | Env schema registered on Condense |
| `.env.example` | Local env template |
| `README.md` | Usage, schemas, delivery semantics |
| `.gitignore` | Python + venv + local `.env` ignores |

## How it works

1. **Startup** — `Config.from_env()` validates required variables
   (`KAFKA_BROKER_URL`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`) and parses
   `TICK_SEC` / `JAM_AFTER_SEC` / `INJECT_JAM`. Any problem raises `ConfigError`
   and the process exits with code `2` before touching Kafka.
2. **Fleet** — `build_routes()` interpolates 8 stops per route between the
   documented endpoints; `build_buses()` places the 8 buses at their spec
   positions with a seeded RNG.
3. **Tick loop** — every `TICK_SEC` the `Simulator` advances each bus
   (`position += speed * dt`, wrapped mod 8000 m) and returns messages:
   one GPS + one load per bus, plus a one-shot traffic event when the jam
   activates.
4. **Jam** — with `INJECT_JAM=true` and `elapsed >= JAM_AFTER_SEC`, `B13` is
   throttled to 2.2 km/h inside the 1900–2700 m band (passengers climbing),
   `B14` is accelerated to 46 km/h, and `TE-JAM-R1S3` is published once.
5. **Shutdown** — `SIGTERM`/`SIGINT` set an `asyncio.Event`; the loop exits and
   `producer.stop()` flushes and closes the connection.

## Deduplication

`seq` is seeded from `int(time.time())` and incremented per message, so a
restart never reuses a sequence number from a previous run — downstream dedup
keyed on `(bus_id, seq)` stays correct across redeploys.

## Verification

```bash
python -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m pytest test_main.py -v
```

Result: **59 passed**.

Coverage includes config validation (missing/blank required vars, bad numbers,
boolean parsing), route geometry and interpolation, bus placement, steady-state
tick output, sequence numbering, ISO-8601 UTC timestamps, wrap-around, jam
activation/threshold/one-shot event, B13 throttling + passenger growth, B14
acceleration, bunching within 3 minutes, producer SASL configuration, and the
`run()` publish loop (topic routing, stop-on-event, producer cleanup on error).

## Notes

- `env_variables.json` is in the **Condense platform schema**
  (`env_name` / `variable_type` / `mandatory` / `default_value` /
  `about_variable`). The `name` / `type` / `required` / `default` /
  `description` variant originally requested was rejected by the platform with
  `INPUT_ERROR: All the Environment Variable Names must be unique` (the parser
  reads `env_name`, so every entry looked unnamed). The requested variant is
  preserved at
  `/home/condense/.copilot/session-state/files/env_variables.user-format.json`.
- No Kubernetes manifests are produced — the platform handles deployment; the
  `Dockerfile` is the only container artifact.
