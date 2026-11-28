# Condense Pipeline Prompts & Configuration Reference

All core stream processing runs on **Zeliot Condense** (`Zuban kesari` workspace) using Vapr-built Python `TRANSFORM` applications connected to Kafka (`SASL_PLAINTEXT` + `SCRAM-SHA-512`).

---

## App 1 — `Bus Clean And Map` (`v1.1`, Transform)
- **Consumer group:** `zuban-kesari_app1_clean`
- **Input:** `zuban-kesari_gps_raw`
- **Output:** `zuban-kesari_positions_clean`
- **Function:** Drops invalid lat/lon/speed pings, deduplicates per-bus `seq`, maps `(lat, lon)` to `current_stop_id`, `next_stop_id`, `at_stop` (`<= 120 m`), and `route_pos_pct`.
- **Verified:** Authenticated via `SCRAM-SHA-512`; live cleaned messages confirmed in `zuban-kesari_positions_clean`.

---

## App 2 — `Bus Headway And Detect` (Stateful Transform)
- **Reference code:** `condense/app2_headway_detect.py`
- **Consumer group:** `zuban-kesari_app2_headway`
- **Input:** `zuban-kesari_positions_clean`
- **Output:** `zuban-kesari_headway`
- **Function:** Maintains per-`(route_id, stop_id)` last bus arrival timestamp in memory. On each stop arrival (`at_stop == true`), computes `actual_hw_sec`, `hw_ratio = actual_hw_sec / 300`, `gap_ahead_sec`, and sets `bunched = true` when `hw_ratio < 0.40` (`< 120s`).
- **Vapr prompt:**
  > Create a stateful Python TRANSFORM consuming `zuban-kesari_positions_clean` with consumer group `zuban-kesari_app2_headway`. Track the last arrival timestamp and `bus_id` per `(route_id, current_stop_id)` when `at_stop` is true (emitting once per stop entry). Compute `actual_hw_sec`, `hw_ratio = actual_hw_sec / 300`, `gap_ahead_sec`, `bunched` (`hw_ratio < 0.40`), and `large_gap_ahead` (`gap_ahead_sec > 480`). Produce JSON keyed by `route_id` to `zuban-kesari_headway`.

---

## App 3 — `Bus Enrich Score And Route` (Multi-Topic Transform & Router)
- **Reference code:** `condense/app3_enrich_score_route.py`
- **Consumer group:** `zuban-kesari_app3_enrich`
- **Inputs:** `zuban-kesari_headway`, `zuban-kesari_positions_clean`, `zuban-kesari_load_raw`, `zuban-kesari_traffic_events`
- **Outputs:**
  - `zuban-kesari_bunching_alerts` (when `hw_ratio < 0.40`: enriched with lead/trailing load %, traffic delay, `severity_score` 0–100, `WARN`/`HIGH`/`CRITICAL`, `recommended_action`, `hold_sec`, `est_wait_reduction_pct`)
  - `zuban-kesari_eta_display` (stop-level ETA + load % + `bunched` flag)
  - `zuban-kesari_metrics` (route-level `active_buses`, `avg_headway_sec`, `headway_cv`, `bunched_pairs`, `avg_wait_sec`)
- **Safety:** Advisory-only recommendations for human control-room dispatchers; never controls buses or signals.
