"""Apache Spark Structured Streaming Job — Pharmacy Queue & Alerting.

Consumes `pharmacy-events-clean` from Kafka via two concurrent StreamingQueries
inside a single SparkSession:
  1. Event & State Query (`/checkpoints/pharmacy_job/events`):
     - `pharmacy_events`       (idempotent cleaned event log)
     - `active_pharmacy_queue` (per-prescription lifecycle WAITING -> DISPENSING -> DISPENSED)
     - `operational_alerts`    (still-waiting/dispensing delay & high pharmacy queue alerts)
  2. Windowed Metrics Query (`/checkpoints/pharmacy_job/metrics`):
     - Computes 1-minute tumbling-window KPIs (`avg_wait_seconds`, `avg_turnaround_seconds`,
       `dispensed_count`) natively in Spark Structured Streaming per `counter_id` and `'ALL'`
       using a watermarked 2-way stream-stream inner join +
       `groupBy(window("event_time", "1 minute"), counter_id)` and upserts finalized windows
       into `pharmacy_metrics`.

A 5-second background daemon thread also runs the same idempotent PostgreSQL
alert-evaluation routine so still-waiting prescription alerts trigger and refresh
even during quiet intervals when no new Kafka messages arrive.
"""

from __future__ import annotations

import logging
import sys
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Optional

from psycopg2.extensions import cursor as PgCursor
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.config import AppConfig, load_config
from common.db import (
    execute_in_transaction,
    resolve_stale_alerts,
    upsert_active_alert,
)
from common.schemas import (
    PHARMACY_ALLOWED_EVENT_TYPES,
    PHARMACY_CLEAN_EVENT_SCHEMA,
    VALID_PRIORITIES,
)
from common.spark_utils import (
    METRIC_WATERMARK_DELAY,
    ensure_utc,
    read_kafka_json_stream,
    run_dual_streaming_job,
    valid_uuid,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("pharmacy_job")

PHARMACY_ALERT_LOCK_ID = 17002
RX_STATUS_RANK = {"WAITING": 1, "DISPENSING": 2, "DISPENSED": 3}


def _valid_item_count(value: Optional[int]) -> Optional[int]:
    if value is None:
        return None
    try:
        iv = int(value)
        return iv if iv >= 1 else None
    except (ValueError, TypeError):
        return None


def _upsert_pharmacy_events(cur: PgCursor, rows: list[dict[str, Any]]) -> int:
    """Insert cleaned pharmacy events idempotently (ON CONFLICT DO NOTHING)."""
    values = []
    seen_ids: set[str] = set()
    for row in rows:
        event_id = row["event_id"]
        if event_id in seen_ids:
            continue
        seen_ids.add(event_id)
        values.append(
            (
                event_id,
                row["event_type"],
                row["event_time"],
                row["ingested_at"],
                row["prescription_id"],
                row["patient_id"],
                row["visit_id"],
                row["department"],
                row["counter_id"],
                row["pharmacist_id"],
                row["priority"] if row["priority"] in VALID_PRIORITIES else None,
                _valid_item_count(row["item_count"]),
                row["payload"],
            )
        )

    if not values:
        return 0

    execute_values(
        cur,
        """
        INSERT INTO pharmacy_events (
            event_id, event_type, event_time, ingested_at,
            prescription_id, patient_id, visit_id, department,
            counter_id, pharmacist_id, priority, item_count, payload
        )
        VALUES %s
        ON CONFLICT (event_id) DO NOTHING
        """,
        values,
        template="(%s::uuid, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)",
        page_size=200,
    )
    return len(values)


def _upsert_active_pharmacy_queue(cur: PgCursor, rows: list[dict[str, Any]]) -> int:
    """Fold prescription lifecycle events in-batch and upsert monotonically into active_pharmacy_queue."""
    prescriptions: dict[str, dict[str, Any]] = {}

    for row in rows:
        event_type = row["event_type"]
        if event_type not in ("RX_RECEIVED", "DISPENSE_START", "DISPENSED"):
            continue
        prescription_id = row["prescription_id"]
        patient_id = row["patient_id"]
        visit_id = row["visit_id"]
        counter_id = row["counter_id"]
        if not prescription_id or not patient_id or not visit_id or not counter_id:
            continue

        rec = prescriptions.get(prescription_id)
        if rec is None:
            rec = {
                "prescription_id": prescription_id,
                "patient_id": patient_id,
                "visit_id": visit_id,
                "department": row["department"],
                "counter_id": counter_id,
                "pharmacist_id": None,
                "priority": "NORMAL",
                "item_count": None,
                "status": "WAITING",
                "rx_received_time": None,
                "dispense_start_time": None,
                "dispensed_time": None,
                "last_event_time": row["event_time"],
            }
            prescriptions[prescription_id] = rec

        if row["event_time"] > rec["last_event_time"]:
            rec["last_event_time"] = row["event_time"]
        if row["department"]:
            rec["department"] = row["department"]
        if row["pharmacist_id"]:
            rec["pharmacist_id"] = row["pharmacist_id"]
        item_cnt = _valid_item_count(row["item_count"])
        if item_cnt is not None:
            rec["item_count"] = item_cnt

        if event_type == "RX_RECEIVED":
            if (
                rec["rx_received_time"] is None
                or row["event_time"] < rec["rx_received_time"]
            ):
                rec["rx_received_time"] = row["event_time"]
            if row["priority"] in VALID_PRIORITIES:
                rec["priority"] = row["priority"]
            target_status = "WAITING"
        elif event_type == "DISPENSE_START":
            if (
                rec["dispense_start_time"] is None
                or row["event_time"] < rec["dispense_start_time"]
            ):
                rec["dispense_start_time"] = row["event_time"]
            target_status = "DISPENSING"
        else:  # DISPENSED
            if (
                rec["dispensed_time"] is None
                or row["event_time"] > rec["dispensed_time"]
            ):
                rec["dispensed_time"] = row["event_time"]
            target_status = "DISPENSED"

        if RX_STATUS_RANK[target_status] > RX_STATUS_RANK[rec["status"]]:
            rec["status"] = target_status

    if not prescriptions:
        return 0

    values = []
    for rec in prescriptions.values():
        wait_seconds: Optional[float] = None
        if (
            rec["rx_received_time"] is not None
            and rec["dispense_start_time"] is not None
        ):
            wait_seconds = max(
                0.0,
                (rec["dispense_start_time"] - rec["rx_received_time"]).total_seconds(),
            )
        turnaround_seconds: Optional[float] = None
        if rec["rx_received_time"] is not None and rec["dispensed_time"] is not None:
            turnaround_seconds = max(
                0.0,
                (rec["dispensed_time"] - rec["rx_received_time"]).total_seconds(),
            )

        values.append(
            (
                rec["prescription_id"],
                rec["patient_id"],
                rec["visit_id"],
                rec["department"],
                rec["counter_id"],
                rec["pharmacist_id"],
                rec["priority"],
                rec["item_count"],
                rec["status"],
                rec["rx_received_time"],
                rec["dispense_start_time"],
                rec["dispensed_time"],
                wait_seconds,
                turnaround_seconds,
                rec["last_event_time"],
            )
        )

    execute_values(
        cur,
        """
        INSERT INTO active_pharmacy_queue (
            prescription_id, patient_id, visit_id, department,
            counter_id, pharmacist_id, priority, item_count, status,
            rx_received_time, dispense_start_time, dispensed_time,
            wait_seconds, turnaround_seconds, last_event_time, updated_at
        )
        VALUES %s
        ON CONFLICT (prescription_id) DO UPDATE SET
            patient_id          = COALESCE(EXCLUDED.patient_id, active_pharmacy_queue.patient_id),
            visit_id            = COALESCE(EXCLUDED.visit_id, active_pharmacy_queue.visit_id),
            department          = COALESCE(EXCLUDED.department, active_pharmacy_queue.department),
            counter_id          = COALESCE(EXCLUDED.counter_id, active_pharmacy_queue.counter_id),
            pharmacist_id       = COALESCE(EXCLUDED.pharmacist_id, active_pharmacy_queue.pharmacist_id),
            priority            = CASE
                                    WHEN EXCLUDED.rx_received_time IS NOT NULL THEN EXCLUDED.priority
                                    ELSE active_pharmacy_queue.priority
                                  END,
            item_count          = COALESCE(EXCLUDED.item_count, active_pharmacy_queue.item_count),
            status              = CASE
                                    WHEN GREATEST(
                                        CASE active_pharmacy_queue.status WHEN 'DISPENSED' THEN 3 WHEN 'DISPENSING' THEN 2 ELSE 1 END,
                                        CASE EXCLUDED.status              WHEN 'DISPENSED' THEN 3 WHEN 'DISPENSING' THEN 2 ELSE 1 END
                                    ) = 3 THEN 'DISPENSED'
                                    WHEN GREATEST(
                                        CASE active_pharmacy_queue.status WHEN 'DISPENSED' THEN 3 WHEN 'DISPENSING' THEN 2 ELSE 1 END,
                                        CASE EXCLUDED.status              WHEN 'DISPENSED' THEN 3 WHEN 'DISPENSING' THEN 2 ELSE 1 END
                                    ) = 2 THEN 'DISPENSING'
                                    ELSE 'WAITING'
                                  END,
            rx_received_time    = LEAST(active_pharmacy_queue.rx_received_time, EXCLUDED.rx_received_time),
            dispense_start_time = LEAST(active_pharmacy_queue.dispense_start_time, EXCLUDED.dispense_start_time),
            dispensed_time      = GREATEST(active_pharmacy_queue.dispensed_time, EXCLUDED.dispensed_time),
            wait_seconds        = CASE
                                    WHEN LEAST(active_pharmacy_queue.rx_received_time, EXCLUDED.rx_received_time) IS NOT NULL
                                     AND LEAST(active_pharmacy_queue.dispense_start_time, EXCLUDED.dispense_start_time) IS NOT NULL
                                    THEN GREATEST(
                                        0.0,
                                        EXTRACT(EPOCH FROM (
                                            LEAST(active_pharmacy_queue.dispense_start_time, EXCLUDED.dispense_start_time)
                                            - LEAST(active_pharmacy_queue.rx_received_time, EXCLUDED.rx_received_time)
                                        ))
                                    )
                                    ELSE COALESCE(active_pharmacy_queue.wait_seconds, EXCLUDED.wait_seconds)
                                  END,
            turnaround_seconds  = CASE
                                    WHEN LEAST(active_pharmacy_queue.rx_received_time, EXCLUDED.rx_received_time) IS NOT NULL
                                     AND GREATEST(active_pharmacy_queue.dispensed_time, EXCLUDED.dispensed_time) IS NOT NULL
                                    THEN GREATEST(
                                        0.0,
                                        EXTRACT(EPOCH FROM (
                                            GREATEST(active_pharmacy_queue.dispensed_time, EXCLUDED.dispensed_time)
                                            - LEAST(active_pharmacy_queue.rx_received_time, EXCLUDED.rx_received_time)
                                        ))
                                    )
                                    ELSE COALESCE(active_pharmacy_queue.turnaround_seconds, EXCLUDED.turnaround_seconds)
                                  END,
            last_event_time     = GREATEST(active_pharmacy_queue.last_event_time, EXCLUDED.last_event_time),
            updated_at          = NOW()
        """,
        values,
        template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())",
        page_size=200,
    )

    return len(values)


def build_pharmacy_windowed_metrics_stream(
    spark: SparkSession, config: AppConfig
) -> DataFrame:
    """Build Spark Structured Streaming 1-minute tumbling-window pharmacy KPIs.

    Uses a lean 2-way watermarked stream-stream inner join pairing RX_RECEIVED
    with DISPENSE_START (`wait_seconds`, emitted immediately on dispense start)
    and DISPENSED (`turnaround_seconds` + `dispensed_count`), then aggregates
    both per-counter and 'ALL' rollups in a single tumbling-window operator.
    """
    rx_received_stream = (
        read_kafka_json_stream(
            spark=spark,
            topic=config.pharmacy_clean_topic,
            schema=PHARMACY_CLEAN_EVENT_SCHEMA,
            config=config,
            allowed_event_types=("RX_RECEIVED",),
        )
        .filter(F.col("prescription_id").isNotNull() & F.col("counter_id").isNotNull())
        .select(
            F.col("prescription_id"),
            F.col("event_time").alias("rx_time"),
        )
        .withWatermark("rx_time", METRIC_WATERMARK_DELAY)
    )

    progress_stream = (
        read_kafka_json_stream(
            spark=spark,
            topic=config.pharmacy_clean_topic,
            schema=PHARMACY_CLEAN_EVENT_SCHEMA,
            config=config,
            allowed_event_types=("DISPENSE_START", "DISPENSED"),
        )
        .filter(F.col("prescription_id").isNotNull() & F.col("counter_id").isNotNull())
        .select(
            F.col("prescription_id"),
            F.col("counter_id"),
            F.col("event_type"),
            F.col("event_time").alias("progress_time"),
        )
        .withWatermark("progress_time", METRIC_WATERMARK_DELAY)
    )

    join_time_bound = f"INTERVAL {config.spark_join_bound_seconds} SECONDS"
    paired = (
        rx_received_stream.alias("r")
        .join(
            progress_stream.alias("p"),
            F.expr(
                "r.prescription_id = p.prescription_id "
                "AND p.progress_time >= r.rx_time "
                f"AND p.progress_time <= r.rx_time + {join_time_bound}"
            ),
            how="inner",
        )
        .select(
            F.explode(F.array(F.col("p.counter_id"), F.lit("ALL"))).alias("counter_id"),
            F.col("p.event_type").alias("event_type"),
            F.col("p.progress_time").alias("event_time"),
            F.greatest(
                F.lit(0.0),
                F.col("p.progress_time").cast("double") - F.col("r.rx_time").cast("double"),
            ).alias("duration_seconds"),
        )
    )

    # Watermark propagates automatically from `p.progress_time` through the inner join
    return (
        paired.groupBy(
            F.window(F.col("event_time"), "1 minute"),
            F.col("counter_id"),
        )
        .agg(
            F.avg(
                F.when(F.col("event_type") == "DISPENSE_START", F.col("duration_seconds"))
            ).alias("avg_wait_seconds"),
            F.avg(
                F.when(F.col("event_type") == "DISPENSED", F.col("duration_seconds"))
            ).alias("avg_turnaround_seconds"),
            F.sum(
                F.when(F.col("event_type") == "DISPENSED", F.lit(1)).otherwise(F.lit(0))
            )
            .cast("int")
            .alias("dispensed_count"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("counter_id"),
            F.col("avg_wait_seconds"),
            F.col("avg_turnaround_seconds"),
            F.col("dispensed_count"),
        )
    )


def process_pharmacy_metrics_batch(
    batch_df: DataFrame, batch_id: int, config: AppConfig
) -> None:
    """Upsert Spark-computed 1-minute tumbling-window KPIs into pharmacy_metrics."""
    rows = batch_df.collect()
    if not rows:
        return

    parsed_metrics: list[tuple[datetime, datetime, str, Optional[float], Optional[float], int]] = []
    skipped = 0
    for r in rows:
        ws = ensure_utc(r["window_start"])
        we = ensure_utc(r["window_end"])
        cid = r["counter_id"]
        if ws is None or we is None or not cid:
            skipped += 1
            continue
        avg_wait = float(r["avg_wait_seconds"]) if r["avg_wait_seconds"] is not None else None
        avg_turn = (
            float(r["avg_turnaround_seconds"])
            if r["avg_turnaround_seconds"] is not None
            else None
        )
        dispensed = int(r["dispensed_count"] or 0)
        parsed_metrics.append((ws, we, cid, avg_wait, avg_turn, dispensed))

    if skipped > 0:
        logger.warning(
            "[pharmacy-metrics batch=%d] skipped %d malformed/incomplete window row(s)",
            batch_id,
            skipped,
        )
    if not parsed_metrics:
        return

    distinct_window_ends = sorted({item[1] for item in parsed_metrics})

    def _write(_conn: Any, cur: PgCursor) -> int:
        # Compute accurate point-in-time active (WAITING + DISPENSING) queue length as of each closed window's window_end
        cur.execute(
            """
            SELECT
                w.window_end,
                q.counter_id,
                COUNT(*)::INTEGER AS queue_length
            FROM unnest(%s::timestamptz[]) AS w(window_end)
            JOIN active_pharmacy_queue q
              ON q.rx_received_time IS NOT NULL
             AND q.rx_received_time <= w.window_end
             AND (q.dispensed_time IS NULL OR q.dispensed_time > w.window_end)
            GROUP BY w.window_end, q.counter_id
            """,
            (distinct_window_ends,),
        )
        queue_by_win_counter: dict[tuple[Optional[datetime], str], int] = {}
        total_by_win: dict[Optional[datetime], int] = defaultdict(int)
        for win_end, cid, cnt in cur.fetchall():
            we_utc = ensure_utc(win_end)
            c_int = int(cnt)
            queue_by_win_counter[(we_utc, cid)] = c_int
            total_by_win[we_utc] += c_int

        values = [
            (
                ws,
                we,
                cid,
                avg_wait,
                avg_turn,
                dispensed,
                total_by_win.get(we, 0)
                if cid == "ALL"
                else queue_by_win_counter.get((we, cid), 0),
            )
            for ws, we, cid, avg_wait, avg_turn, dispensed in parsed_metrics
        ]

        execute_values(
            cur,
            """
            INSERT INTO pharmacy_metrics (
                window_start, window_end, counter_id,
                avg_wait_seconds, avg_turnaround_seconds,
                dispensed_count, current_queue_length, updated_at
            )
            VALUES %s
            ON CONFLICT (window_start, window_end, counter_id) DO UPDATE SET
                avg_wait_seconds       = COALESCE(EXCLUDED.avg_wait_seconds, pharmacy_metrics.avg_wait_seconds),
                avg_turnaround_seconds = COALESCE(EXCLUDED.avg_turnaround_seconds, pharmacy_metrics.avg_turnaround_seconds),
                dispensed_count        = EXCLUDED.dispensed_count,
                current_queue_length   = EXCLUDED.current_queue_length,
                updated_at             = NOW()
            """,
            values,
            template="(%s, %s, %s, %s, %s, %s, %s, NOW())",
            page_size=100,
        )
        return len(values)

    upserted = execute_in_transaction(config, _write)
    logger.info(
        "[pharmacy-metrics batch=%d] upserted_windows=%d",
        batch_id,
        upserted,
    )


def evaluate_pharmacy_alerts_in_tx(cur: PgCursor, config: AppConfig) -> tuple[int, int]:
    """Evaluate and upsert/auto-resolve pharmacy operational alerts inside a transaction.

    Uses a transaction-scoped PostgreSQL advisory lock so concurrent invocations
    from Spark `foreachBatch` and the 5-second background sweeper never race.
    """
    cur.execute("SELECT pg_advisory_xact_lock(%s)", (PHARMACY_ALERT_LOCK_ID,))

    # 1. Still-waiting / still-dispensing prescription delay alerts
    wait_threshold = config.pharmacy_wait_alert_seconds
    cur.execute(
        """
        SELECT
            prescription_id,
            patient_id,
            department,
            counter_id,
            priority,
            status,
            EXTRACT(
                EPOCH FROM (
                    NOW() - COALESCE(rx_received_time, dispense_start_time, last_event_time)
                )
            ) AS elapsed_seconds
        FROM active_pharmacy_queue
        WHERE status IN ('WAITING', 'DISPENSING')
          AND EXTRACT(
                EPOCH FROM (
                    NOW() - COALESCE(rx_received_time, dispense_start_time, last_event_time)
                )
              ) >= %s
        """,
        (wait_threshold,),
    )
    breaching_rx = cur.fetchall()
    active_wait_keys: list[str] = []
    for (
        prescription_id,
        patient_id,
        department,
        counter_id,
        priority,
        status,
        elapsed_sec,
    ) in breaching_rx:
        elapsed_val = round(float(elapsed_sec), 1)
        alert_key = f"PHARMACY_WAIT:{prescription_id}"
        active_wait_keys.append(alert_key)
        severity = (
            "CRITICAL"
            if elapsed_val >= wait_threshold * 2.0 or priority == "CRITICAL"
            else "WARNING"
        )
        upsert_active_alert(
            cur,
            alert_key=alert_key,
            source_domain="PHARMACY",
            alert_type="PHARMACY_RX_WAIT_DELAY",
            severity=severity,
            entity_id=prescription_id,
            department=department,
            threshold_value=wait_threshold,
            actual_value=elapsed_val,
            message=(
                f"Prescription {prescription_id} (patient {patient_id}, {counter_id}, "
                f"status={status}) delayed for {elapsed_val:.1f}s "
                f"(threshold: {wait_threshold:.1f}s)"
            ),
        )
    resolved_waits = resolve_stale_alerts(
        cur,
        source_domain="PHARMACY",
        alert_type="PHARMACY_RX_WAIT_DELAY",
        active_alert_keys=active_wait_keys,
    )

    # 2. Pharmacy pickup queue threshold alerts (total 'ALL' + per counter_id)
    active_queue_keys: list[str] = []

    total_threshold = config.pharmacy_queue_alert_threshold
    cur.execute(
        """
        SELECT COUNT(*)::INTEGER
        FROM active_pharmacy_queue
        WHERE status IN ('WAITING', 'DISPENSING')
        """
    )
    total_active = int(cur.fetchone()[0])
    if total_active >= total_threshold:
        alert_key = "PHARMACY_QUEUE:ALL"
        active_queue_keys.append(alert_key)
        severity = "CRITICAL" if total_active >= total_threshold * 2 else "WARNING"
        upsert_active_alert(
            cur,
            alert_key=alert_key,
            source_domain="PHARMACY",
            alert_type="PHARMACY_QUEUE_HIGH",
            severity=severity,
            entity_id="ALL",
            department=None,
            threshold_value=float(total_threshold),
            actual_value=float(total_active),
            message=(
                f"Total pharmacy active queue reached {total_active} prescriptions "
                f"(threshold: {total_threshold})"
            ),
        )

    counter_threshold = config.pharmacy_counter_queue_alert_threshold
    cur.execute(
        """
        SELECT counter_id, COUNT(*)::INTEGER AS active_count
        FROM active_pharmacy_queue
        WHERE status IN ('WAITING', 'DISPENSING')
        GROUP BY counter_id
        HAVING COUNT(*) >= %s
        """,
        (counter_threshold,),
    )
    for counter_id, active_count in cur.fetchall():
        alert_key = f"PHARMACY_QUEUE:{counter_id}"
        active_queue_keys.append(alert_key)
        severity = (
            "CRITICAL" if active_count >= counter_threshold * 2 else "WARNING"
        )
        upsert_active_alert(
            cur,
            alert_key=alert_key,
            source_domain="PHARMACY",
            alert_type="PHARMACY_QUEUE_HIGH",
            severity=severity,
            entity_id=counter_id,
            department=None,
            threshold_value=float(counter_threshold),
            actual_value=float(active_count),
            message=(
                f"Pharmacy counter {counter_id} active queue reached {active_count} "
                f"prescriptions (threshold: {counter_threshold})"
            ),
        )

    resolved_queues = resolve_stale_alerts(
        cur,
        source_domain="PHARMACY",
        alert_type="PHARMACY_QUEUE_HIGH",
        active_alert_keys=active_queue_keys,
    )

    return len(active_wait_keys) + len(active_queue_keys), resolved_waits + resolved_queues


def run_pharmacy_alert_sweep(config: AppConfig) -> None:
    """Standalone idempotent alert sweep invoked by the 5-second background thread."""
    active_cnt, resolved_cnt = execute_in_transaction(
        config,
        lambda _conn, cur: evaluate_pharmacy_alerts_in_tx(cur, config),
    )
    if active_cnt > 0 or resolved_cnt > 0:
        logger.info(
            "[pharmacy-sweep] active_alerts=%d auto_resolved=%d",
            active_cnt,
            resolved_cnt,
        )


def process_pharmacy_batch(
    batch_df: DataFrame, batch_id: int, config: AppConfig
) -> None:
    """Spark foreachBatch sink for cleaned pharmacy events, live state, and alerts."""
    raw_rows = batch_df.collect()
    if not raw_rows:
        return

    parsed_rows: list[dict[str, Any]] = []
    skipped = 0
    for r in raw_rows:
        event_id = valid_uuid(r["event_id"])
        event_time = ensure_utc(r["event_time"])
        ingested_at = ensure_utc(r["ingested_at"]) or datetime.now(timezone.utc)
        if (
            not event_id
            or event_time is None
            or not r["prescription_id"]
            or not r["patient_id"]
            or not r["visit_id"]
            or not r["counter_id"]
        ):
            skipped += 1
            continue
        parsed_rows.append(
            {
                "event_id": event_id,
                "event_type": r["event_type"],
                "event_time": event_time,
                "ingested_at": ingested_at,
                "prescription_id": r["prescription_id"],
                "patient_id": r["patient_id"],
                "visit_id": r["visit_id"],
                "department": r["department"],
                "counter_id": r["counter_id"],
                "pharmacist_id": r["pharmacist_id"],
                "priority": r["priority"],
                "item_count": r["item_count"],
                "payload": r["payload"],
                "kafka_offset": int(r["kafka_offset"]),
            }
        )

    if skipped > 0:
        logger.warning(
            "[pharmacy-events batch=%d] skipped %d malformed/incomplete row(s)",
            batch_id,
            skipped,
        )
    if not parsed_rows:
        return

    parsed_rows.sort(key=lambda row: (row["event_time"], row["kafka_offset"]))

    def _write(_conn: Any, cur: PgCursor) -> tuple[int, int, int, int]:
        ev_cnt = _upsert_pharmacy_events(cur, parsed_rows)
        rx_cnt = _upsert_active_pharmacy_queue(cur, parsed_rows)
        active_alerts, resolved_alerts = evaluate_pharmacy_alerts_in_tx(cur, config)
        return ev_cnt, rx_cnt, active_alerts, resolved_alerts

    ev_cnt, rx_cnt, active_alerts, resolved_alerts = execute_in_transaction(
        config, _write
    )

    logger.info(
        "[pharmacy-events batch=%d] events=%d prescriptions=%d active_alerts=%d resolved=%d",
        batch_id,
        ev_cnt,
        rx_cnt,
        active_alerts,
        resolved_alerts,
    )


def main() -> None:
    config = load_config()
    logger.info(
        "Starting Pharmacy Streaming Job (topic=%s, ui_port=%d, join_bound=%ds, wait_threshold=%.1fs, total_queue=%d, counter_queue=%d)",
        config.pharmacy_clean_topic,
        config.pharmacy_ui_port,
        config.spark_join_bound_seconds,
        config.pharmacy_wait_alert_seconds,
        config.pharmacy_queue_alert_threshold,
        config.pharmacy_counter_queue_alert_threshold,
    )

    run_dual_streaming_job(
        job_label="Pharmacy Streaming Job",
        app_name="PharmacyQueueStreaming",
        ui_port=config.pharmacy_ui_port,
        config=config,
        events_query_name="pharmacy_events_and_state",
        metrics_query_name="pharmacy_1m_windowed_metrics",
        events_checkpoint_subpath="pharmacy_job/events",
        metrics_checkpoint_subpath="pharmacy_job/metrics",
        build_events_stream=lambda spark, cfg: read_kafka_json_stream(
            spark=spark,
            topic=cfg.pharmacy_clean_topic,
            schema=PHARMACY_CLEAN_EVENT_SCHEMA,
            config=cfg,
            allowed_event_types=PHARMACY_ALLOWED_EVENT_TYPES,
        ),
        build_metrics_stream=build_pharmacy_windowed_metrics_stream,
        process_events_batch=process_pharmacy_batch,
        process_metrics_batch=process_pharmacy_metrics_batch,
        sweeper_name="pharmacy",
        sweep_fn=run_pharmacy_alert_sweep,
        job_logger=logger,
    )


if __name__ == "__main__":
    main()
    sys.exit(0)
