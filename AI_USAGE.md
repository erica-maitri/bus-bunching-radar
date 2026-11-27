# AI Usage Log

This file records AI-assisted artifacts generated during **Configure 2026** and how each output was verified by the human team.

| Step | Artifact / File | What AI Generated | How Verified |
| :--- | :--- | :--- | :--- |
| Pre-0 | `.gitignore`, `.env.example`, `AI_USAGE.md` | Secret-safe repo scaffolding and env template | Pending user check |
| Step 0 | `docs/PLAN.md` | Topic JSON schemas, 2x8 bus network, Condense pipeline stages, 5-min demo script, Mermaid diagram, simulation scope | Reviewed in planning phase |
| Step 2 | `requirements.txt`, `src/common/kafka_config.py`, `src/generator/network.py`, `src/generator/test_connectivity.py`, `src/generator/run_generator.py` | Env-based Kafka config, 2x8 synthetic bus network, connectivity check, and `--inject-jam` telemetry generator | Verified `test_connectivity.py` (2 brokers online, all 8 `zuban-kesari_*` topics OK) and live smoke run to Kafka |
| Step 3 | Condense `Bus Clean And Map` (`v1.1`) + `condense/PROMPTS.md` | Vapr-generated Python `TRANSFORM` app cleaning/deduping GPS pings and mapping to 8-stop R1/R2 routes | Deployed `v1.1` on Condense (`SCRAM-SHA-512` auth log confirmed); verified live output records in `zuban-kesari_positions_clean` |
