# Bus Bunching Radar

Real-time **bus bunching detection and human-in-the-loop dispatcher assistant** built on **Zeliot Condense** (Managed Kafka + Vapr Python Transforms).

> **Safety & Sandbox Scope:** All telemetry is synthetic (`2 routes × 8 stops, 8 buses`). The system only surfaces advisory hold recommendations to a human control-room dispatcher and never controls real vehicles or traffic signals.

---

## 1. The Mobility Problem & User

- **Problem:** On high-frequency city routes, a minor delay causes a lead bus to pick up extra boarding passengers, slowing it further while the trailing bus catches up. Two or three buses arrive together, followed by a 20+ minute gap.
- **User:** A **control-room dispatcher** at a city bus operator who needs early detection and an actionable hold recommendation (*"Hold bus B14 for 3 min at next stop R1-S4 (Tech Park)"*) before passengers are stranded.

---

## 2. Streaming Architecture on Condense

```
Local Generator (--inject-jam)
   ├──► zuban-kesari_gps_raw
   ├──► zuban-kesari_load_raw
   └──► zuban-kesari_traffic_events
           │
           ▼  [Zeliot Condense — 3 Vapr Transform Apps]
   App 1: Clean & Map ──────────► zuban-kesari_positions_clean
   App 2: Stateful Headway ─────► zuban-kesari_headway (flags hw_ratio < 0.40)
   App 3: Enrich, Score & Route ► zuban-kesari_bunching_alerts
                                ► zuban-kesari_eta_display
                                ► zuban-kesari_metrics
           │
           ▼
   Flask + SSE Backend (src/dashboard/app.py) ──► Leaflet Control-Room UI
```

See [docs/PLAN.md](docs/PLAN.md) for full JSON schemas and [condense/PROMPTS.md](condense/PROMPTS.md) for Condense App 1–3 definitions.

---

## 3. Quickstart

### Install dependencies
```bash
pip install -r requirements.txt
```

### Live Condense Mode (Recommended)
1. Copy `.env.example` to `.env` and fill in your Condense Kafka credentials.
2. Verify broker & all 8 `zuban-kesari_*` topics:
   ```bash
   python src/generator/test_connectivity.py
   ```
3. Start the synthetic telemetry generator (add `--inject-jam` to trigger bunching at `R1-S3`):
   ```bash
   python src/generator/run_generator.py --inject-jam
   ```
4. Start the dispatcher dashboard:
   ```bash
   python src/dashboard/app.py
   ```
   Open `http://127.0.0.1:5000`.

### Offline UI Preview (`--demo`)
To preview the full dashboard + map + jam injection without Kafka credentials:
```bash
python src/dashboard/app.py --demo
```

### Run Unit Tests
```bash
python -m unittest discover -s tests -v
```
