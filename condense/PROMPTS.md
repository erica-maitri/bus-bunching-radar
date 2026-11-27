# Condense Pipeline Prompts & Configuration Reference

All core stream processing runs on **Zeliot Condense** (`Zuban kesari` workspace) using Vapr-built Python `TRANSFORM` applications connected to Kafka (`SASL_PLAINTEXT` + `SCRAM-SHA-512`).

## App 1 — `Bus Clean And Map` (`v1.1`, Transform)
- **Consumer group:** `zuban-kesari_app1_clean`
- **Input:** `zuban-kesari_gps_raw`
- **Output:** `zuban-kesari_positions_clean`
- **Function:** Drops invalid lat/lon/speed pings, deduplicates per-bus `seq`, maps `(lat, lon)` to `current_stop_id`, `next_stop_id`, `at_stop` (`<= 120 m`), and `route_pos_pct`.
- **Verified:** Authenticated via `SCRAM-SHA-512`; live cleaned messages confirmed in `zuban-kesari_positions_clean`.
