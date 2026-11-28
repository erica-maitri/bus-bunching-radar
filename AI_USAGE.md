# AI Usage Log

This file records AI-assisted artifacts generated during **Configure 2026** and how each output was verified by the human team.

| Step | Artifact / File | What AI Generated | How Verified |
| :--- | :--- | :--- | :--- |
| Pre-0 | `.gitignore`, `.env.example`, `AI_USAGE.md` | Secret-safe repo scaffolding and env template | Verified `.env` excluded from Git via `git status` |
| Step 0 | `docs/PLAN.md` | Topic JSON schemas, 2x8 bus network, Condense pipeline stages, 5-min demo script, Mermaid diagram, simulation scope | Reviewed against hackathon rules and topic specs |
| Step 2 | `requirements.txt`, `src/common/kafka_config.py`, `src/generator/network.py`, `src/generator/test_connectivity.py`, `src/generator/run_generator.py` | Env-based Kafka config, 2x8 synthetic bus network, connectivity check, and `--inject-jam` telemetry generator | Verified `test_connectivity.py` (2 brokers online, all 9 `zuban-kesari_*` topics OK) and live smoke run |
| Step 3 | Condense `Bus Clean And Map` (`v1.1`) + `condense/PROMPTS.md` | Vapr-generated Python `TRANSFORM` app cleaning/deduping GPS pings and mapping to 8-stop R1/R2 routes | Deployed `v1.1` on Condense (`SCRAM-SHA-512` auth log confirmed, 59 unit tests); verified live output records in `zuban-kesari_positions_clean` |
| Step 4 | Condense `Bus Headway Detector` (`v1.3`) + `condense/bus-headway-detector/` + `tests/test_pipeline.py` | Stateful headway & bunching detection using `route_pos_pct` + stop arrivals, `90s` cooldown, ISO-8601 `ts` fix, offline Docker wheels | Deployed `v1.3` on Condense (`SCRAM-SHA-512` auth log confirmed); verified live `zuban-kesari_headway` and `zuban-kesari_bunching_alerts` |
| Step 5 | Condense `Bus Enrich Score Route` (`v1.0`) + `condense/bus-enrich-score-route/` | Multi-topic join with load/traffic, severity scoring, heuristic hold + Osuna-Newell wait reduction, throttled ETA & metrics routing to `alerts_enriched` | Passed 47/47 pytest cases in Condense; verified live `CRITICAL` alerts (`severity_score: 88`), `eta_display`, and `metrics` in Kafka |
| Step 6 | `src/dashboard/app.py`, `src/dashboard/templates/index.html` | Flask + SSE live Kafka consumer (`alerts_enriched`, `eta_display`, `metrics`, `positions_clean`), Leaflet OpenStreetMap UI, advisory banner | Verified live 8-bus tracking, jam highlight, alert cards, counterfactual chart, and `unittest` (3/3 OK) |
| Step 7 | `README.md`, `docs/WRITEUP.md`, `DECLARATIONS.md`, `condense/PROMPTS.md` | Setup/reproduction guide, Mermaid diagram, hackathon write-up, license & AI declarations, repo cleanup | Verified all env names (zero secrets), file links, `unittest` & `validate_accuracy.py`, and secret scan |
