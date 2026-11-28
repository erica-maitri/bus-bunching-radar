"""Environment-based Kafka configuration for Zeliot Condense (SASL_PLAINTEXT + SCRAM-SHA-512)."""

import os
from pathlib import Path
from dotenv import load_dotenv

# Load .env from repo root if present; never hardcode credentials.
_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(_ROOT / ".env")

REQUIRED_TOPICS = (
    "gps_raw",
    "load_raw",
    "traffic_events",
    "positions_clean",
    "headway",
    "bunching_alerts",
    "alerts_enriched",
    "eta_display",
    "metrics",
)


def get_topic_prefix() -> str:
    prefix = os.getenv("KAFKA_TOPIC_PREFIX", "zuban-kesari_").strip()
    if not prefix.startswith("zuban-kesari_"):
        raise ValueError("KAFKA_TOPIC_PREFIX must start with 'zuban-kesari_'")
    return prefix


def topic_name(suffix: str) -> str:
    return f"{get_topic_prefix()}{suffix}"


def group_name(suffix: str) -> str:
    prefix = os.getenv("KAFKA_CONSUMER_GROUP_PREFIX", "zuban-kesari_").strip()
    if not prefix.startswith("zuban-kesari_"):
        raise ValueError("KAFKA_CONSUMER_GROUP_PREFIX must start with 'zuban-kesari_'")
    return f"{prefix}{suffix}"


def get_base_kafka_conf() -> dict:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "").strip()
    username = os.getenv("KAFKA_SASL_USERNAME", "").strip()
    password = os.getenv("KAFKA_SASL_PASSWORD", "").strip()
    protocol = os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT").strip()
    mechanism = os.getenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512").strip()

    missing = [
        name
        for name, val in (
            ("KAFKA_BOOTSTRAP_SERVERS", bootstrap),
            ("KAFKA_SASL_USERNAME", username),
            ("KAFKA_SASL_PASSWORD", password),
        )
        if not val or val.startswith("your-")
    ]
    if missing:
        raise RuntimeError(
            f"Missing or placeholder Kafka env vars in .env: {', '.join(missing)}"
        )

    return {
        "bootstrap.servers": bootstrap,
        "security.protocol": protocol,
        "sasl.mechanism": mechanism,
        "sasl.username": username,
        "sasl.password": password,
    }
