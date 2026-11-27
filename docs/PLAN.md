# Bus Bunching Radar — Architecture & Planning (`Step 0`)

> **Guardrail:** Real-time synthetic telemetry only. The system provides human-in-the-loop recommendations for a city bus control-room dispatcher and never controls buses or traffic signals.

---

## 1. Topic JSON Message Schemas (`zuban-kesari_*`)

All 8 topics use JSON payloads and `zuban-kesari_` naming.

### `zuban-kesari_gps_raw` *(key: `bus_id`)*
```json
{
  "bus_id": "B14",
  "route_id": "R1",
  "ts": "2026-11-28T10:00:05Z",
  "lat": 12.9716,
  "lon": 77.5946,
  "speed_kmh": 28.4,
  "seq": 412
}
```

### `zuban-kesari_load_raw` *(key: `bus_id`)*
```json
{
  "bus_id": "B14",
  "route_id": "R1",
  "ts": "2026-11-28T10:00:05Z",
  "passengers": 42,
  "capacity": 60
}
```

### `zuban-kesari_traffic_events` *(key: `route_id`)*
```json
{
  "event_id": "TE-09",
  "route_id": "R1",
  "stop_id": "R1-S3",
  "ts": "2026-11-28T10:01:00Z",
  "delay_sec": 180,
  "severity": "HIGH",
  "active": true
}
```

### `zuban-kesari_positions_clean` *(key: `route_id`)*
```json
{
  "bus_id": "B14",
  "route_id": "R1",
  "ts": "2026-11-28T10:00:05Z",
  "lat": 12.9716,
  "lon": 77.5946,
  "speed_kmh": 28.4,
  "route_pos_pct": 31.2,
  "current_stop_id": "R1-S3",
  "next_stop_id": "R1-S4",
  "at_stop": true
}
```

### `zuban-kesari_headway` *(key: `route_id`)*
```json
{
  "route_id": "R1",
  "stop_id": "R1-S3",
  "bus_id": "B14",
  "lead_bus_id": "B13",
  "ts": "2026-11-28T10:02:10Z",
  "scheduled_hw_sec": 300,
  "actual_hw_sec": 95,
  "hw_ratio": 0.32,
  "gap_ahead_sec": 495
}
```

### `zuban-kesari_bunching_alerts` *(key: `route_id`)*
*(Emitted on detection in Stage 2, enriched with load, traffic, severity, and recommendation in Stage 3)*
```json
{
  "alert_id": "AL-104",
  "route_id": "R1",
  "ts": "2026-11-28T10:02:12Z",
  "trailing_bus_id": "B14",
  "lead_bus_id": "B13",
  "stop_id": "R1-S3",
  "actual_hw_sec": 95,
  "scheduled_hw_sec": 300,
  "hw_ratio": 0.32,
  "lead_load_pct": 88,
  "trailing_load_pct": 35,
  "traffic_delay_sec": 180,
  "severity": "CRITICAL",
  "severity_score": 86,
  "recommended_action": "Hold bus B14 for 3 min at next stop R1-S4 (Tech Park)",
  "hold_sec": 180,
  "est_wait_reduction_pct": 28
}
```

### `zuban-kesari_eta_display` *(key: `route_id`)*
```json
{
  "route_id": "R1",
  "stop_id": "R1-S4",
  "bus_id": "B14",
  "ts": "2026-11-28T10:02:12Z",
  "eta_sec": 190,
  "load_pct": 35,
  "bunched": true
}
```

### `zuban-kesari_metrics` *(key: `route_id`)*
```json
{
  "route_id": "R1",
  "ts": "2026-11-28T10:02:15Z",
  "active_buses": 4,
  "avg_headway_sec": 295,
  "headway_cv": 0.42,
  "bunched_pairs": 1,
  "avg_wait_sec": 218
}
```

---

## 2. Synthetic Bus Network (2 Routes × 8 Stops, 8 Buses)

- **Route `R1` — Central Corridor** *(scheduled headway: `300s` / 5 min; 4 buses: `B11`, `B12`, `B13`, `B14`)*
  1. `R1-S1` Central Station *(hub)*
  2. `R1-S2` Market Square
  3. `R1-S3` City Hall
  4. `R1-S4` Tech Park
  5. `R1-S5` General Hospital
  6. `R1-S6` University Gate
  7. `R1-S7` City Stadium
  8. `R1-S8` North Depot *(loops to `R1-S1`)*

- **Route `R2` — Crosstown Express** *(scheduled headway: `300s` / 5 min; 4 buses: `B21`, `B22`, `B23`, `B24`)*
  1. `R2-S1` West Gate
  2. `R2-S2` Arts District
  3. `R2-S3` Central Station *(hub transfer)*
  4. `R2-S4` Riverfront
  5. `R2-S5` Metro Mall
  6. `R2-S6` Midtown
  7. `R2-S7` Airport Road
  8. `R2-S8` East Terminal *(loops to `R2-S1`)*

---

## 3. Condense Pipeline Stages (Vapr Applications)

1. **App 1 — Clean & Map (`gps_raw` → `positions_clean`)**
   - Drop invalid/null coordinates, out-of-range speeds, and duplicate `(bus_id, seq)` pings.
   - Snap coordinates to route progress (`route_pos_pct`), `current_stop_id`, and `next_stop_id`.
2. **App 2 — Stateful Headway & Detection (`positions_clean` → `headway` + raw `bunching_alerts`)**
   - Maintain per-`(route_id, stop_id)` state of last bus arrival timestamp.
   - Compute `actual_hw_sec` and `hw_ratio = actual_hw_sec / scheduled_hw_sec`; write to `zuban-kesari_headway`.
   - Emit an alert candidate when `hw_ratio < 0.40` (headway `< 40%` of scheduled interval) or a large gap (`> 1.6×` scheduled interval) opens ahead.
3. **App 3 — Enrich, Score & Route (`bunching_alerts` + `load_raw` + `traffic_events` → `bunching_alerts`, `eta_display`, `metrics`)**
   - Join each bunching event with latest passenger load (`load_raw`) and active corridor traffic delays (`traffic_events`).
   - Compute `severity_score` (`0–100`), map to `WARN` / `HIGH` / `CRITICAL`, generate human-readable hold recommendation + `est_wait_reduction_pct`, and route outputs to `zuban-kesari_bunching_alerts`, `zuban-kesari_eta_display`, and `zuban-kesari_metrics`.

---

## 4. 5-Minute Video Demo Script

1. **0:00–0:45 — Scenario & Baseline:** Explain bus bunching problem. Show live Leaflet dashboard with all 8 buses moving evenly on `R1` and `R2` (`bunched_pairs: 0`, green KPIs).
2. **0:45–1:45 — Generator & Condense Pipeline:** Show local Python generator streaming to `zuban-kesari_gps_raw` and `zuban-kesari_load_raw`, and show the 3 deployed Condense Applications running live.
3. **1:45–3:00 — Inject Traffic Jam (`--inject-jam`):** Run `--inject-jam` to publish a slowdown on `zuban-kesari_traffic_events` at `R1-S3`. Watch lead bus `B13` slow and crowd while trailing `B14` catches up.
4. **3:00–4:15 — Alert & Recommendation:** Inspect output messages in Condense/Kafka portal (`headway`, `bunching_alerts`, `eta_display`, `metrics`) and watch the dashboard display the `CRITICAL` alert + *"Hold bus B14 for 3 min at next stop..."* with wait-time improvement.
5. **4:15–5:00 — Simulation Scope & Guardrails:** Show the *"Simulated data. Recommendations only."* banner and summarize what is simulated vs. live Condense stream processing.

---

## 5. Architecture Diagram

```mermaid
flowchart LR
  Gen["Local Python Generator (--inject-jam)"] --> GPS["zuban-kesari_gps_raw"]
  Gen --> Load["zuban-kesari_load_raw"]
  Gen --> Traf["zuban-kesari_traffic_events"]

  subgraph Condense["Zeliot Condense (Managed Kafka + Vapr Apps)"]
    GPS --> App1["App 1: Validate, Clean & Map Stop"]
    App1 --> Pos["zuban-kesari_positions_clean"]
    Pos --> App2["App 2: Stateful Headway & Detect (<40%)"]
    App2 --> HW["zuban-kesari_headway"]
    App2 --> RawAlert["Bunching Candidate"]
    RawAlert --> App3["App 3: Join Load+Traffic, Score & Route"]
    Load --> App3
    Traf --> App3
    App3 --> Alerts["zuban-kesari_bunching_alerts"]
    App3 --> ETA["zuban-kesari_eta_display"]
    App3 --> Met["zuban-kesari_metrics"]
  end

  Alerts --> Flask["Local Flask + SSE Backend"]
  ETA --> Flask
  Met --> Flask
  Pos --> Flask
  Flask --> UI["Leaflet Control-Room Dashboard (Recommendations Only)"]
```

---

## 6. What Is Simulated

- **Bus GPS Telemetry (`gps_raw`):** Synthetic movement along 2 city corridors (8 stops each, 8 buses total) with realistic speed jitter and occasional noisy/duplicate pings to test cleaning.
- **Passenger Load (`load_raw`):** Synthetic boarding/alighting counts coupled to headway gaps (delayed buses accumulate more waiting passengers).
- **Traffic Jams (`traffic_events`):** Synthetic corridor slowdown injected on demand via `--inject-jam` to trigger bunching within ~2 minutes.
- **Dispatcher Actions:** Recommendations are displayed for human review only; no physical buses, drivers, or traffic signals are connected or controlled.
