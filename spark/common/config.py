"""Central configuration for Project 17 Spark Structured Streaming jobs.

All settings can be overridden via environment variables while providing
sensible defaults tuned for the local Docker Compose stack and generator
normal-vs-busy profiles.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env_str(name: str, default: str) -> str:
    value = os.getenv(name)
    return value.strip() if value is not None and value.strip() else default


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    cleaned = raw.strip()
    try:
        return int(cleaned)
    except ValueError as exc:
        raise ValueError(
            f"Invalid integer value for environment variable {name}={cleaned!r}"
        ) from exc


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    cleaned = raw.strip()
    try:
        return float(cleaned)
    except ValueError as exc:
        raise ValueError(
            f"Invalid float value for environment variable {name}={cleaned!r}"
        ) from exc


@dataclass(frozen=True)
class AppConfig:
    """Runtime configuration shared by Clinic and Pharmacy streaming jobs."""

    # Kafka settings
    kafka_bootstrap_servers: str
    clinic_clean_topic: str
    pharmacy_clean_topic: str
    kafka_starting_offsets: str
    kafka_max_offsets_per_trigger: int

    # PostgreSQL settings
    pg_host: str
    pg_port: int
    pg_database: str
    pg_user: str
    pg_password: str

    # Spark & streaming execution settings
    checkpoint_base_dir: str
    trigger_interval: str
    shuffle_partitions: int
    spark_join_bound_seconds: int
    clinic_ui_port: int
    pharmacy_ui_port: int
    alert_sweep_interval_seconds: float

    # Operational alert thresholds (quiet in generator normal mode, trigger in busy mode)
    clinic_wait_alert_seconds: float
    clinic_dept_queue_alert_threshold: int
    pharmacy_wait_alert_seconds: float
    pharmacy_queue_alert_threshold: int
    pharmacy_counter_queue_alert_threshold: int

    def pg_connect_kwargs(self) -> dict[str, object]:
        """Return keyword arguments suitable for psycopg2.connect()."""
        return {
            "host": self.pg_host,
            "port": self.pg_port,
            "dbname": self.pg_database,
            "user": self.pg_user,
            "password": self.pg_password,
            "connect_timeout": 10,
        }

    def checkpoint_path(self, job_name: str) -> str:
        """Return checkpoint directory for a named streaming job."""
        return os.path.join(self.checkpoint_base_dir, job_name)


def load_config() -> AppConfig:
    """Load configuration from environment variables with project defaults."""
    config = AppConfig(
        kafka_bootstrap_servers=_env_str("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        clinic_clean_topic=_env_str("KAFKA_CLINIC_CLEAN_TOPIC", "clinic-events-clean"),
        pharmacy_clean_topic=_env_str("KAFKA_PHARMACY_CLEAN_TOPIC", "pharmacy-events-clean"),
        kafka_starting_offsets=_env_str("KAFKA_STARTING_OFFSETS", "earliest"),
        kafka_max_offsets_per_trigger=_env_int("KAFKA_MAX_OFFSETS_PER_TRIGGER", 2000),
        pg_host=_env_str("PG_HOST", "postgres"),
        pg_port=_env_int("PG_PORT", 5432),
        pg_database=_env_str("PG_DATABASE", "clinic_queue"),
        pg_user=_env_str("PG_USER", "admin"),
        pg_password=_env_str("PG_PASSWORD", "admin123"),
        checkpoint_base_dir=_env_str("SPARK_CHECKPOINT_DIR", "/checkpoints"),
        trigger_interval=_env_str("SPARK_TRIGGER_INTERVAL", "3 seconds"),
        shuffle_partitions=_env_int("SPARK_SHUFFLE_PARTITIONS", 3),
        spark_join_bound_seconds=_env_int("SPARK_JOIN_BOUND_SECONDS", 300),
        clinic_ui_port=_env_int("CLINIC_SPARK_UI_PORT", 4040),
        pharmacy_ui_port=_env_int("PHARMACY_SPARK_UI_PORT", 4041),
        alert_sweep_interval_seconds=_env_float("ALERT_SWEEP_INTERVAL_SECONDS", 5.0),
        clinic_wait_alert_seconds=_env_float("CLINIC_WAIT_ALERT_SECONDS", 10.0),
        clinic_dept_queue_alert_threshold=_env_int("CLINIC_DEPT_QUEUE_ALERT_THRESHOLD", 5),
        pharmacy_wait_alert_seconds=_env_float("PHARMACY_WAIT_ALERT_SECONDS", 10.0),
        pharmacy_queue_alert_threshold=_env_int("PHARMACY_QUEUE_ALERT_THRESHOLD", 8),
        pharmacy_counter_queue_alert_threshold=_env_int(
            "PHARMACY_COUNTER_QUEUE_ALERT_THRESHOLD", 4
        ),
    )
    if config.spark_join_bound_seconds < 1:
        raise ValueError(
            f"SPARK_JOIN_BOUND_SECONDS must be >= 1 (got {config.spark_join_bound_seconds})"
        )
    if config.shuffle_partitions < 1:
        raise ValueError(
            f"SPARK_SHUFFLE_PARTITIONS must be >= 1 (got {config.shuffle_partitions})"
        )
    if config.kafka_max_offsets_per_trigger < 1:
        raise ValueError(
            f"KAFKA_MAX_OFFSETS_PER_TRIGGER must be >= 1 (got {config.kafka_max_offsets_per_trigger})"
        )
    if config.alert_sweep_interval_seconds <= 0:
        raise ValueError(
            f"ALERT_SWEEP_INTERVAL_SECONDS must be > 0 (got {config.alert_sweep_interval_seconds})"
        )
    return config
