# Project Write-Up — Bus Bunching Radar (Configure 2026)

## 1. The Mobility Problem
On high-frequency urban bus corridors (5-minute scheduled headway), a small intersection delay sets off a positive feedback loop (Daganzo instability): the delayed lead bus encounters more waiting passengers at each stop, dwelling longer and slowing further, while the trailing bus encounters empty stops and catches up. By the time buses visually clump together, passengers downstream face 10–20 minute gaps and severe crowding. Control-room dispatchers typically spot bunching only after service has already collapsed.

## 2. Our Solution
**Bus Bunching Radar** is a real-time, human-in-the-loop dispatcher assistant:
- **Detects bunching early** by tracking live bus spacing and stop arrivals per route against scheduled headway (`300s`), flagging compression below `40%` (`< 120s`) or large upstream gaps (`> 160%`).
- **Scores operational severity (0–100)** by combining headway collapse, lead/trailing passenger load imbalance, and active traffic disruptions.
- **Recommends a human advisory** (e.g., *"Hold bus B14 for 2.5 min at next stop R1-S3"*) alongside an estimated passenger wait-time reduction computed from the Osuna-Newell headway-variance model and a 10-minute counterfactual comparison (`No Hold` vs. `Optimal Hold`).
- **Safety guardrail:** Strictly advisory — never controls vehicles or traffic signals.

## 3. How We Used Zeliot Condense
All core stream ingestion, cleaning, stateful headway calculation, enrichment, routing, and audit sinking run inside **Zeliot Condense** (`Zuban kesari` workspace) using **5 Vapr-built Python connectors** (**1 Input Connector + 3 Transform Apps + 1 Output Connector**, well under the 10-connector workspace limit), wired over Condense-managed Kafka (`SASL_PLAINTEXT`, `SCRAM-SHA-512`, `zuban-kesari_*` prefixes):

0. **`bus-telemetry-simulator` (`v1.0`, Input Connector):** Runs synthetic 8-bus telemetry across 2 circular corridors directly inside Condense, emitting `zuban-kesari_gps_raw`, `zuban-kesari_load_raw`, and configurable `INJECT_JAM` slowdowns to `zuban-kesari_traffic_events` (with a local CLI fallback in `src/generator/run_generator.py`).

1. **`bus-clean-and-map` (`v1.1`):** Consumes `zuban-kesari_gps_raw`, drops out-of-bounds/invalid pings, deduplicates per-bus `seq`, maps `(lat, lon)` to the nearest stop and `next_stop_id` on the 8-stop `R1`/`R2` corridors, and writes to `zuban-kesari_positions_clean`.
2. **`bus-headway-detector` (`v1.3`):** Consumes `zuban-kesari_positions_clean`, maintains in-memory per-route stop arrival state and `route_pos_pct * LOOP_LENGTH_M / 100` loop positions, computes `actual_hw_sec`, `hw_ratio`, and `gap_ahead_sec`, writes every update to `zuban-kesari_headway`, and emits cooldown-gated (`90s`) alerts to `zuban-kesari_bunching_alerts` when `hw_ratio < 0.40` or `gap_ahead_sec > 480s`.
3. **`bus-enrich-score-route` (`v1.0`):** Consumes `zuban-kesari_bunching_alerts`, `headway`, `positions_clean`, `load_raw`, and `traffic_events`; joins live load and active traffic delays; computes severity (`WARN`/`HIGH`/`CRITICAL`), heuristic `hold_sec`, and Osuna-Newell `est_wait_reduction_pct`; and routes outputs (throttled to `2s` per route for ETA/metrics) to `zuban-kesari_alerts_enriched`, `zuban-kesari_eta_display`, and `zuban-kesari_metrics` without writing back to `bunching_alerts`.
4. **`bus-alert-audit-sink` (`v1.0`, Output Connector):** Consumes `zuban-kesari_alerts_enriched` and `zuban-kesari_metrics` (`zuban-kesari_app5_audit`), writes a session audit log (`/tmp/alert_audit.jsonl`), keeps a 200-alert in-memory ring buffer, and logs structured alert summaries to Condense `Logs`.

## 4. Tech Stack
- **Streaming Platform:** Zeliot Condense (Applications + Vapr AI + Managed Apache Kafka with `SASL_PLAINTEXT` / `SCRAM-SHA-512`)
- **Condense Microservices:** Python 3.11, `aiokafka` (`0.11.0` / `0.15.0`), Docker
- **Telemetry Generator & Local Backend:** Python 3.13, `confluent-kafka` (`2.6.1`), `python-dotenv` (`1.0.1`), `Flask` (`3.1.0`) + Server-Sent Events (SSE)
- **Control-Room Frontend:** HTML5/CSS3/JS, Leaflet `1.9.4` (via `cdnjs`) on OpenStreetMap tiles

## 5. Challenges Faced
- **Network / Port `9093` Firewall:** Campus Wi-Fi blocked outbound TCP `9093` (`_TRANSPORT` failures locally), resolved by isolating local producer/consumer runs on mobile hotspot while running Condense builds over Wi-Fi.
- **Condense Build Server PyPI Timeouts:** Docker builds inside Condense timed out reaching `pypi.org`. Solved cleanly by pre-packaging Linux `manylinux` `cp311` wheels for `aiokafka` and `typing-extensions` and installing via `pip install --no-index --find-links=/wheels`.
- **Restart `seq` Deduplication Drop:** Restarting the local generator initially reset `seq` to `1`, causing stateful App 1 to discard pings as duplicates. Fixed by seeding `bus.seq` from epoch seconds (`int(time.time())`).
- **Preventing Feedback Loops:** Writing enriched alerts back to `zuban-kesari_bunching_alerts` risked re-consumption loops; resolved by isolating App 3's output on `zuban-kesari_alerts_enriched` plus a defensive `enriched`/`severity_score` skip guard.

## 6. Limitations
- **In-memory state resets on restart:** All per-route state (last `seq`, stop arrivals, load cache, headway history) lives in container memory and resets if a Condense pod restarts; alerts may pause briefly until headway state refills.
- **Wait-time modeling assumptions (modeled, not measured):** `est_wait_reduction_pct` (Osuna-Newell) and the 10-minute Digital-Twin counterfactual curves are **modeled estimates** assuming random (Poisson) passenger arrivals and idealized post-hold equalization (`CV -> 0`), not real-world field measurements.
- **Heuristic hold & advisory-only scope:** Condense App 3 uses a bounded heuristic (`clamp(0.5 * (H0 - H_actual), 60, 240)`) for advisory display, not tuned or validated against real operations. A human dispatcher decides.
- **Scale and inputs:** Tested with 8 simulated buses on 2 routes (single instance each); passenger load and traffic delays are synthetic (no live AVL/GTFS-RT feed). Behavior at city scale (hundreds of buses, partitioning, throughput) is not tested.
- **No durable storage:** `bus-alert-audit-sink` writes a session audit log to ephemeral `/tmp/alert_audit.jsonl`, which is wiped if the pod restarts; historical alerts and KPIs are not persisted to an external database.

## 7. Next Steps
- Persist Condense App 2/3 state in an external store (e.g., Redis or compacted Kafka state topics) for restart recovery.
- Ingest live city GTFS-RT vehicle positions and stop schedules via a Condense Input connector.
- Track actual post-advisory headway recovery in real time when a dispatcher clicks **Acknowledge Hold**.
