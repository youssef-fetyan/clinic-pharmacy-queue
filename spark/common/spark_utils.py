"""Reusable SparkSession builder, Kafka stream reader, and dual-query lifecycle runner.

Tuned for low-RAM WSL2 execution across two dedicated 1024m containers
(`spark-clinic` on :4040 and `spark-pharmacy` on :4041).
"""

from __future__ import annotations

import logging
import signal
import threading
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Optional, Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import StructType

from common.config import AppConfig
from common.db import BackgroundAlertSweeper, close_pool, init_pool, wait_for_postgres

logger = logging.getLogger(__name__)

METRIC_WATERMARK_DELAY = "5 seconds"


def ensure_utc(dt: Optional[datetime]) -> Optional[datetime]:
    """Normalize a naive or timezone-aware datetime to UTC."""
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def valid_uuid(value: Optional[str]) -> Optional[str]:
    """Return canonical lowercase UUID string or None if invalid."""
    if not value:
        return None
    try:
        return str(uuid.UUID(value))
    except (ValueError, AttributeError, TypeError):
        return None


def build_spark_session(app_name: str, ui_port: int, config: AppConfig) -> SparkSession:
    """Create a SparkSession tuned for low-memory local Structured Streaming."""
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", str(config.shuffle_partitions))
        .config("spark.default.parallelism", str(config.shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "true")
        .config("spark.ui.port", str(ui_port))
        .config("spark.ui.bindAddress", "0.0.0.0")
        .config("spark.ui.retainedJobs", "50")
        .config("spark.ui.retainedStages", "50")
        .config("spark.ui.retainedTasks", "500")
        .config("spark.sql.ui.retainedExecutions", "50")
        .config("spark.sql.streaming.minBatchesToRetain", "5")
        .config("spark.sql.streaming.schemaInference", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_kafka_json_stream(
    spark: SparkSession,
    topic: str,
    schema: StructType,
    config: AppConfig,
    allowed_event_types: Sequence[str] | None = None,
) -> DataFrame:
    """Read a Kafka topic as a Structured Stream and parse JSON payloads safely.

    Returns a DataFrame with all schema fields flattened, `event_time` and
    `ingested_at` parsed as UTC `TimestampType`, and `payload` holding the
    raw cleaned UTF-8 JSON string for JSONB persistence.
    """
    raw_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.kafka_bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", config.kafka_starting_offsets)
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", str(config.kafka_max_offsets_per_trigger))
        .load()
    )

    parsed_df = raw_df.select(
        F.col("value").cast("string").alias("payload"),
        F.from_json(F.col("value").cast("string"), schema).alias("data"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
    )

    # Null-safe field extraction and timestamp conversion
    select_exprs = [
        F.trim(F.col("data.event_id")).alias("event_id"),
        F.upper(F.trim(F.col("data.event_type"))).alias("event_type"),
        F.to_timestamp(F.col("data.event_time")).alias("event_time"),
        F.coalesce(
            F.to_timestamp(F.col("data.ingested_at")),
            F.current_timestamp(),
        ).alias("ingested_at"),
    ]

    handled = {"event_id", "event_type", "event_time", "ingested_at"}
    for field in schema.fields:
        if field.name in handled:
            continue
        col_ref = F.col(f"data.{field.name}")
        if field.dataType.simpleString() == "string":
            expr = F.when(F.length(F.trim(col_ref)) > 0, F.trim(col_ref)).otherwise(
                F.lit(None).cast("string")
            )
            if field.name in ("priority", "status", "outcome"):
                expr = F.upper(expr)
            select_exprs.append(expr.alias(field.name))
        else:
            select_exprs.append(col_ref.alias(field.name))

    select_exprs.extend(
        [
            F.col("payload"),
            F.col("kafka_partition"),
            F.col("kafka_offset"),
        ]
    )

    clean_df = parsed_df.select(*select_exprs).filter(
        F.col("event_id").isNotNull()
        & (F.length(F.col("event_id")) > 0)
        & F.col("event_type").isNotNull()
        & F.col("event_time").isNotNull()
    )

    if allowed_event_types:
        clean_df = clean_df.filter(F.col("event_type").isin(list(allowed_event_types)))

    return clean_df


def run_dual_streaming_job(
    *,
    job_label: str,
    app_name: str,
    ui_port: int,
    config: AppConfig,
    events_query_name: str,
    metrics_query_name: str,
    events_checkpoint_subpath: str,
    metrics_checkpoint_subpath: str,
    build_events_stream: Callable[[SparkSession, AppConfig], DataFrame],
    build_metrics_stream: Callable[[SparkSession, AppConfig], DataFrame],
    process_events_batch: Callable[[DataFrame, int, AppConfig], None],
    process_metrics_batch: Callable[[DataFrame, int, AppConfig], None],
    sweeper_name: str,
    sweep_fn: Callable[[AppConfig], None],
    job_logger: Optional[logging.Logger] = None,
) -> None:
    """Run a dual-query Spark Structured Streaming job + 5s alert sweeper with clean lifecycle."""
    log = job_logger or logger
    wait_for_postgres(config)
    init_pool(config)
    spark = build_spark_session(app_name, ui_port, config)

    events_stream_df = build_events_stream(spark, config)
    metrics_stream_df = build_metrics_stream(spark, config)

    sweeper = BackgroundAlertSweeper(
        name=sweeper_name,
        interval_seconds=config.alert_sweep_interval_seconds,
        sweep_fn=lambda: sweep_fn(config),
    )

    stop_event = threading.Event()
    events_query: Optional[StreamingQuery] = None
    metrics_query: Optional[StreamingQuery] = None

    def _handle_shutdown(signum: int, _frame: Any) -> None:
        log.info("Received signal %d — requesting clean %s shutdown", signum, job_label)
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_shutdown)
    signal.signal(signal.SIGTERM, _handle_shutdown)

    try:
        sweeper.start()
        events_ckpt = config.checkpoint_path(events_checkpoint_subpath)
        metrics_ckpt = config.checkpoint_path(metrics_checkpoint_subpath)

        events_query = (
            events_stream_df.writeStream.queryName(events_query_name)
            .outputMode("update")
            .trigger(processingTime=config.trigger_interval)
            .option("checkpointLocation", events_ckpt)
            .foreachBatch(lambda df, bid: process_events_batch(df, bid, config))
            .start()
        )
        metrics_query = (
            metrics_stream_df.writeStream.queryName(metrics_query_name)
            .outputMode("append")
            .trigger(processingTime=config.trigger_interval)
            .option("checkpointLocation", metrics_ckpt)
            .foreachBatch(lambda df, bid: process_metrics_batch(df, bid, config))
            .start()
        )
        log.info(
            "%s StreamingQueries started (events=%s, metrics=%s)",
            job_label,
            events_query.id,
            metrics_query.id,
        )

        while not stop_event.is_set():
            if not events_query.isActive or not metrics_query.isActive:
                for q in (events_query, metrics_query):
                    exc = q.exception()
                    if exc is not None:
                        raise RuntimeError(f"StreamingQuery '{q.name}' failed: {exc}")
                break
            stop_event.wait(1.0)
    except KeyboardInterrupt:
        log.info("Interrupted by user")
    finally:
        sweeper.stop()
        for q in (metrics_query, events_query):
            if q is not None and q.isActive:
                q.stop()
        spark.stop()
        close_pool()
        log.info("%s exited cleanly", job_label)
