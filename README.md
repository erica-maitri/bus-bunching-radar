# Bus Bunching Radar

Real-time **bus bunching detection and human-in-the-loop control-room dispatcher assistant** built on **Zeliot Condense** (Managed Kafka + 5 Vapr Python connectors: **1 Input Connector + 3 Transform Apps + 1 Output Connector**).

> **Simulated data. Recommendations only.** All telemetry is synthetic (`2 routes × 8 stops, 8 buses`). The system only surfaces advisory hold recommendations to a human dispatcher and never controls real buses or traffic signals.

---

## 1. Problem & Target User

- **Problem:** On high-frequency city corridors, a small traffic delay causes a lead bus to pick up extra passengers and slow down further while the trailing bus catches up. Buses arrive in pairs ("bunching"), leaving huge headway gaps and overcrowded lead buses, and dispatchers find out too late.
- **Target User:** A **city bus control-room dispatcher** who needs real-time bunching detection, severity scoring, and an actionable hold advisory (e.g., *"Hold bus B14 for 2.5 min at next stop R1-S3"*) with an estimated passenger wait-time improvement.

---

## 2. Architecture Diagram

![Bus Bunching Radar Architecture](docs/architecture.png)

*(Source diagram: [docs/architecture.svg](docs/architecture.svg))*

```mermaid
flowchart LR
  subgraph Condense["Zeliot Condense Managed Kafka + 5 Connectors (1 Input + 3 Transforms + 1 Output)"]
    Sim["Input: bus-telemetry-simulator (v1.0)"] --> GPS["zuban-kesari_gps_raw"]
    Sim --> Load["zuban-kesari_load_raw"]
    Sim --> Traf["zuban-kesari_traffic_events"]
    GPS --> App1["Transform 1: bus-clean-and-map (v1.1)"]
    App1 --> Pos["zuban-kesari_positions_clean"]
    Pos --> App2["Transform 2: bus-headway-detector (v1.3)"]
    App2 --> HW["zuban-kesari_headway"]
    App2 --> RawAlert["zuban-kesari_bunching_alerts"]
    RawAlert --> App3["Transform 3: bus-enrich-score-route (v1.0)"]
    Pos --> App3
    HW --> App3
    Load --> App3
    Traf --> App3
    App3 --> Enr["zuban-kesari_alerts_enriched"]
    App3 --> ETA["zuban-kesari_eta_display"]
    App3 --> Met["zuban-kesari_metrics"]
    Enr --> Sink["Output: bus-alert-audit-sink (v1.0)"]
    Met --> Sink
  end

  Pos --> Flask["Local Flask + SSE Backend (src/dashboard/app.py)"]
  Load --> Flask
  Traf --> Flask
  HW --> Flask
  Enr --> Flask
  ETA --> Flask
  Met --> Flask
  Flask --> UI["Leaflet Control-Room Dashboard (Advisory Only)"]
```

---

## 3. What Is Simulated

- **Bus GPS Telemetry (`zuban-kesari_gps_raw`):** Synthetic coordinates, speeds, and monotonic sequence numbers along two 8-stop circular corridors (`R1` Central Corridor & `R2` Crosstown Express, 4 buses per route = 8 buses total), plus occasional out-of-bounds/duplicate pings to exercise App 1's validator.
- **Passenger Boarding (`zuban-kesari_load_raw`):** Synthetic passenger counts (`passengers`, `capacity`) coupled to traffic slowdowns.
- **Traffic Disruptions (`zuban-kesari_traffic_events`):** Synthetic slowdown at `R1-S3 (City Hall)` injected on demand with `--inject-jam`.
- **Dispatcher Actions:** Recommendations (`Acknowledge Hold`) and the 10-minute digital-twin counterfactual rollout are advisory simulations only — zero real vehicles or signals are connected.

---

## 4. Setup & Dependencies

### Prerequisites
- Python **3.11+**
- Access to the **Zeliot Condense** Kafka cluster (`SASL_PLAINTEXT` + `SCRAM-SHA-512`) with all 9 `zuban-kesari_*` topics created and all 5 Condense connectors running (`1 Input + 3 Transforms + 1 Output`).

### Install Local Dependencies
```bash
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\pip install -r requirements.txt
# macOS/Linux:
# .venv/bin/pip install -r requirements.txt
```

### Environment Variables *(names only — never commit real values)*
Copy `.env.example` to `.env` and populate your cluster values locally:
- `KAFKA_BOOTSTRAP_SERVERS` — Kafka broker `host:port`
- `KAFKA_SECURITY_PROTOCOL` — `SASL_PLAINTEXT`
- `KAFKA_SASL_MECHANISM` — `SCRAM-SHA-512`
- `KAFKA_SASL_USERNAME` — Team Kafka username (`zuban-kesari`)
- `KAFKA_SASL_PASSWORD` — Team Kafka secret password *(kept local in `.env`)*
- `KAFKA_TOPIC_PREFIX` — `zuban-kesari_`
- `KAFKA_CONSUMER_GROUP_PREFIX` — `zuban-kesari_`
- `FLASK_PORT` — Local dashboard port (default `5000`)

*(Condense apps 1–3 read their matching container env vars defined in each app's `env_variables.json` under `condense/`.)*

---

## 5. How to Run & Reproduce the Demo

### Mode A — 100% Condense Pipeline (Recommended: 5/10 Connectors)
All ingestion, cleaning, headway calculation, enrichment, routing, and audit sink storage run on **Zeliot Condense**:
1. Ensure all **5 Condense connectors** are **`● Running`** in `Pipelines`:
   - `bus-telemetry-simulator` (`INPUT_CONNECTOR`, set `INJECT_JAM=true`, `JAM_AFTER_SEC=20` for demo jam or `false` for baseline)
   - `bus-clean-and-map` (`TRANSFORM`)
   - `bus-headway-detector` (`TRANSFORM`)
   - `bus-enrich-score-route` (`TRANSFORM`)
   - `bus-alert-audit-sink` (`OUTPUT_CONNECTOR`, writes a session audit log to `/tmp/alert_audit.jsonl` and logs alert summaries to Condense stdout)
2. Verify Kafka connectivity & all 9 topics locally:
   ```powershell
   .\.venv\Scripts\python src\generator\test_connectivity.py
   ```
3. Start the Flask + SSE Control-Room Dashboard locally:
   ```powershell
   .\.venv\Scripts\python src\dashboard\app.py
   ```
   Open `http://127.0.0.1:5000` in your browser.

### Mode B — Local Generator Fallback (`--inject-jam`)
If you pause `bus-telemetry-simulator` on Condense (`Stop`/remove deployment) and want interactive CLI control from your laptop:
1. Keep the 3 Condense `TRANSFORM` apps running.
2. Start the dashboard (`Terminal 1`):
   ```powershell
   .\.venv\Scripts\python src\dashboard\app.py
   ```
3. Start the local synthetic telemetry generator (`Terminal 2`):
   ```powershell
   .\.venv\Scripts\python src\generator\run_generator.py --inject-jam
   ```
4. **Observe End-to-End Flow (~2–3 minutes):**
   - Initially all 8 buses (`B11–B14`, `B21–B24`) cruise at ~24 km/h (`~300s` scheduled headway).
   - Jam injection slows lead bus `B13` at `R1-S3 (City Hall)` and increases boarding load while trailing `B14` speeds ahead.
   - App 2 (`bus-headway-detector`) detects headway compression `< 40%` of `300s` (`< 120s`) and emits to `zuban-kesari_bunching_alerts`.
   - App 3 (`bus-enrich-score-route`) joins `load_raw` + `traffic_events`, computes severity (`CRITICAL`), heuristic hold duration, and modeled Osuna-Newell wait reduction, and routes to `zuban-kesari_alerts_enriched`, `zuban-kesari_eta_display`, and `zuban-kesari_metrics`.
   - The dashboard highlights bunched buses in red and displays the hold recommendation, `E2E` latency (ms), and modeled digital-twin counterfactual recovery curve.

### Offline UI Preview & Unit Tests
```powershell
# Preview dashboard UI without Kafka credentials:
.\.venv\Scripts\python src\dashboard\app.py --demo

# Run unit tests & accuracy benchmark:
.\.venv\Scripts\python -m unittest discover -s tests -v
.\.venv\Scripts\python tests\validate_accuracy.py
```

---

## 6. Assumptions & Limitations

- **No durable storage / state resets on restart:** Condense Apps 1–3 keep sequence deduplication, stop arrivals, load cache, and headway state in memory, and `bus-alert-audit-sink` writes its session audit log to ephemeral `/tmp/alert_audit.jsonl`. If a Condense pod restarts, state and `/tmp` logs are wiped and rebuilt from subsequent events; alerts may pause briefly until headway state refills.
- **Osuna-Newell wait-time assumption (modeled, not field-measured):** `avg_wait_sec = (avg_hw / 2) * (1 + CV^2)`, `est_wait_reduction_pct`, and the 10-minute Digital-Twin counterfactual curve are **modeled analytical estimates** assuming uniform random passenger arrivals on high-frequency (`<= 5 min`) corridors and idealized post-hold equalization (`CV -> 0`), not real-world empirical wait measurements.
- **Heuristic hold sizing:** `hold_sec` in Condense App 3 (`clamp(0.5 * (H0 - H_actual), 60, 240)`) is a fast real-time heuristic for advisory display, not tuned or validated against real operations. A human dispatcher decides.
- **Scale and inputs:** Tested with 8 simulated buses on 2 routes (single instance each); passenger load and traffic delays are synthetic. Behavior at city scale (hundreds of buses, partitioning, throughput) is not tested.
- **Synthetic corridor:** Coordinates represent two stylized 8-stop loops in Bengaluru; no live transit agency AVL/GTFS-RT feed is connected.

See [docs/WRITEUP.md](docs/WRITEUP.md), [docs/PLAN.md](docs/PLAN.md), [DECLARATIONS.md](DECLARATIONS.md), and [AI_USAGE.md](AI_USAGE.md).
