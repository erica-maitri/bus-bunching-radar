# Condense Pipeline Prompts & Configuration Reference

All core stream ingestion, processing, routing, and audit sinking run on **Zeliot Condense** (`Zuban kesari` workspace) using **5 deployed Python connectors** (**1 Input Connector + 3 Transform Apps + 1 Output Connector**, `5/10` connector limit used), connected directly to Kafka (`SASL_PLAINTEXT` + `SCRAM-SHA-512`).

---

## Input Connector — `Bus Telemetry Simulator` (`v1.0`, Input Connector)
- **Outputs:** `zuban-kesari_gps_raw`, `zuban-kesari_load_raw`, `zuban-kesari_traffic_events`
- **Function:** Simulates 8 buses across 2 circular 8-stop routes (`R1`, `R2`), seeding `seq` from `int(time.time())`, with `INJECT_JAM` (`true`/`false`) + `JAM_AFTER_SEC` (`20`) to trigger `TE-JAM-R1S3` and bunching directly on Condense (`59` hermetic unit tests passed).

---

## App 1 — `Bus Clean And Map` (`v1.1`, Transform)
- **Consumer group:** `zuban-kesari_app1_clean`
- **Input:** `zuban-kesari_gps_raw`
- **Output:** `zuban-kesari_positions_clean`
- **Function:** Drops invalid lat/lon/speed pings, deduplicates per-bus `seq`, maps `(lat, lon)` to `current_stop_id`, `next_stop_id`, `at_stop` (`<= 120 m`), and `route_pos_pct`.
- **Verified:** Authenticated via `SCRAM-SHA-512`; live cleaned records verified in `zuban-kesari_positions_clean`.

---

## App 2 — `Bus Headway Detector` (`v1.3`, Stateful Transform)
- **Source copy:** `condense/bus-headway-detector/`
- **Consumer group:** `zuban-kesari_app2_headway`
- **Input:** `zuban-kesari_positions_clean`
- **Outputs:** `zuban-kesari_headway`, `zuban-kesari_bunching_alerts`
- **Function:** Keeps in-memory per-route stop arrival state `(route_id, current_stop_id)` and loop position `dist_m = (route_pos_pct / 100) * LOOP_LENGTH_M` (`8000 m`, `6.667 m/s`, `300 s` scheduled headway). Computes `actual_hw_sec`, `hw_ratio`, and `gap_ahead_sec`; emits `zuban-kesari_headway` and triggers cooldown-gated (`90s`) alerts to `zuban-kesari_bunching_alerts` when `hw_ratio < 0.40` or `gap_ahead_sec > 480s`.
- **Verified:** Live records verified in `zuban-kesari_headway` and `zuban-kesari_bunching_alerts` under `--inject-jam`.

---

## App 3 — `Bus Enrich Score Route` (`v1.0`, Multi-Topic Transform & Router)
- **Source copy:** `condense/bus-enrich-score-route/`
- **Consumer group:** `zuban-kesari_app3_enrich`
- **Inputs:** `zuban-kesari_bunching_alerts`, `zuban-kesari_headway`, `zuban-kesari_positions_clean`, `zuban-kesari_load_raw`, `zuban-kesari_traffic_events`
- **Outputs:**
  - `zuban-kesari_alerts_enriched` (joins `passengers`/`capacity` load % and active traffic `delay_sec`, computes `severity_score` 0–100, heuristic `hold_sec`, Osuna-Newell `est_wait_reduction_pct`, human-readable `recommended_action`; never writes back to `bunching_alerts`)
  - `zuban-kesari_eta_display` (throttled every `2s` per route; distance-to-next-stop / `max(speed_mps, MIN_SPEED_MPS)`)
  - `zuban-kesari_metrics` (throttled every `2s` per route; `active_buses`, `avg_headway_sec`, `headway_cv`, `bunched_pairs`, Osuna-Newell `avg_wait_sec`)
- **Verified:** `47` unit tests passed in Condense; live enriched alerts (`severity: CRITICAL`, `severity_score: 88`), ETAs, and metrics verified in Kafka and rendered on the Flask dashboard.

---

## Output Connector — `Bus Alert Audit Sink` (`v1.0`, Output Connector)
- **Consumer group:** `zuban-kesari_app5_audit`
- **Inputs:** `zuban-kesari_alerts_enriched`, `zuban-kesari_metrics`
- **Function:** Writes a session audit log to ephemeral `/tmp/alert_audit.jsonl` (`AUDIT_LOG_PATH`, wiped on restart), keeps a 200-entry in-memory buffer + latest per-route metrics, and logs structured alert summaries to stdout (`33/33` hermetic tests passed; container HTTP probes on port `8080` are internal-only).
