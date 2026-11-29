# Declarations — Libraries, Assets, AI Tools & Outside Help

## 1. Reused Code & Templates
- **Original hackathon work:** All Python modules, the 5 Condense Vapr connectors (`bus-telemetry-simulator`, `bus-clean-and-map`, `bus-headway-detector`, `bus-enrich-score-route`, `bus-alert-audit-sink`), synthetic bus generator, Flask + SSE backend, HTML/CSS/JS control-room UI, and tests were authored during the **Configure 2026** 48-hour build window.
- **No pre-existing project backend or third-party application templates** were reused.

---

## 2. Third-Party Libraries & Assets

| Component | Version | License | Source / Usage |
| :--- | :--- | :--- | :--- |
| `confluent-kafka` | `2.6.1` | Apache License 2.0 | PyPI — local Kafka producer, consumer & admin check |
| `python-dotenv` | `1.0.1` | BSD-3-Clause | PyPI — loading local `.env` credentials |
| `Flask` (with Werkzeug, Jinja2, Click, itsdangerous, blinker, MarkupSafe) | `3.1.0` | BSD-3-Clause | PyPI — local web server & SSE `/stream` endpoint |
| `aiokafka` (`async-timeout`, `packaging`, `typing-extensions`) | `0.11.0` / `0.15.0` | Apache License 2.0 | PyPI — async Kafka client inside Condense `TRANSFORM` containers |
| `Leaflet` | `1.9.4` | BSD-2-Clause | `cdnjs.cloudflare.com` — interactive map rendering |
| `OpenStreetMap` map tiles | Live | ODbL 1.0 | `tile.openstreetmap.org` — Bengaluru street basemap |
| `Inter` & `JetBrains Mono` fonts | Webfont | SIL Open Font License 1.1 | Google Fonts CDN — dashboard typography |

---

## 3. AI Tools Used & Human Verification
- **Antigravity (Google Deepmind coding assistant):** Used for step-by-step architecture planning, Condense debugging, Python generator/dashboard code, unit tests, and documentation drafting. Every generated file was reviewed by the team, verified via `unittest` (`tests/test_pipeline.py`), accuracy benchmark (`tests/validate_accuracy.py`), live Kafka connectivity checks (`test_connectivity.py`), and end-to-end live streaming tests.
- **Zeliot Vapr & Condense Coding Agent:** Used inside the Zeliot Condense platform to scaffold, test, register environment schemas (`env_variables.json`), and build/publish all 5 Condense connectors (`bus-telemetry-simulator`, `bus-clean-and-map`, `bus-headway-detector`, `bus-enrich-score-route`, `bus-alert-audit-sink`). Every app was verified via Condense container logs (`SCRAM-SHA-512` auth), hermetic unit test suites (`59`, `52`, `47`, `59`, and `33` cases respectively), and live Kafka topic inspection across all 9 `zuban-kesari_*` topics.
- **Claude (Anthropic):** Used by the team for Vapr prompt refinement, pipeline/code reviews (catching `route_pos_pct` vs `lat/lon` consistency, separate `zuban-kesari_alerts_enriched` output topic, and Osuna-Newell calculation specs), README/limitations review, and submission checklist audits. Every suggestion was cross-checked by the team against the running code, unit tests, and live Kafka stream before adoption.
- **Credentials & Security:** No Kafka passwords or `.env` secrets were committed to Git or pasted into external AI prompts; all credentials were injected locally via `.env` and Condense's masked deployment fields.

---

## 4. Outside Help
- None. All work was completed by the registered hackathon team (`Zuban kesari` / `erica-maitri` & `San the cyberpunk`).
