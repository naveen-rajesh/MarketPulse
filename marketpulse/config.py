"""Everything configurable comes from env vars so the same image runs locally and on ECS."""
from __future__ import annotations

import os
from dataclasses import dataclass


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str = _env("KAFKA_BOOTSTRAP", "localhost:9092")
    topic_ticks: str = _env("TOPIC_TICKS", "ticks.raw")
    topic_anomalies: str = _env("TOPIC_ANOMALIES", "anomalies")

    s3_bucket: str = _env("S3_BUCKET", "marketpulse-events")
    s3_prefix: str = _env("S3_PREFIX", "raw")
    s3_endpoint: str | None = os.environ.get("S3_ENDPOINT")  # set for MinIO, unset on AWS

    model_path: str = _env("MODEL_PATH", "models/ae.npz")
    symbols: tuple[str, ...] = tuple(_env("SYMBOLS", "AAPL,MSFT,NVDA,TSLA,AMZN,JPM").split(","))

    # detector knobs
    baseline_window: int = int(_env("BASELINE_WINDOW", "300"))
    z_threshold: float = float(_env("Z_THRESHOLD", "5.0"))
    stale_after: int = int(_env("STALE_AFTER", "30"))
    cooldown_ticks: int = int(_env("COOLDOWN_TICKS", "15"))


settings = Settings()
