"""Apache Spark Structured Streaming Job — Outpatient Clinic Queue & Alerting.

Consumes `clinic-events-clean` from Kafka via two concurrent StreamingQueries
inside a single SparkSession:
  1. Event & State Query (`/checkpoints/clinic_job/events`):
     - `clinic_events`       (idempotent cleaned event log)
     - `room_status`         (live consultation room state, guarded against out-of-order overwrites)
     - `active_clinic_queue` (per-visit lifecycle WAITING -> IN_CONSULT -> COMPLETED)
     - `operational_alerts`  (still-waiting patient delay & high department queue alerts)
  2. Windowed Metrics Query (`/checkpoints/clinic_job/metrics`):
     - Computes 1-minute tumbling-window KPIs (`avg_wait_seconds`, `avg_consult_seconds`,
       `completed_consults`) natively in Spark Structured Streaming using watermarked
       2-way stream-stream inner joins + `groupBy(window("event_time", "1 minute"), department)`
       and upserts finalized windows into `clinic_metrics`.

A 5-second background daemon thread also runs the same idempotent PostgreSQL
alert-evaluation routine so still-waiting alerts trigger and refresh even when
no new Kafka events arrive.
"""

from __future__ import annotations

import logging
import sys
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
    CLINIC_ALLOWED_EVENT_TYPES,
    CLINIC_CLEAN_EVENT_SCHEMA,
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
logger = logging.getLogger("clinic_job")

CLINIC_ALERT_LOCK_ID = 17001
VALID_ROOM_STATUSES = {"AVAILABLE", "OCCUPIED", "CLEANING", "OUT_OF_SERVICE"}
VALID_OUTCOMES = {"COMPLETED", "REFERRED", "FOLLOW_UP"}
VISIT_STATUS_RANK = {"WAITING": 1, "IN_CONSULT": 2, "COMPLETED": 3}


def _upsert_clinic_events(cur: PgCursor, rows: list[dict[str, Any]]) -> int:
    """Insert cleaned clinic events idempotently (ON CONFLICT DO NOTHING)."""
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
                row["patient_id"],
                row["visit_id"],
                row["department"],
                row["room_id"],
                row["doctor_id"],
                row["kiosk_id"],
                row["priority"] if row["priority"] in VALID_PRIORITIES else None,
                row["status"] if row["status"] in VALID_ROOM_STATUSES else None,
                row["prescription_issued"],
                row["outcome"] if row["outcome"] in VALID_OUTCOMES else None,
                row["payload"],
            )
        )

    if not values:
        return 0

    execute_values(
        cur,
        """
        INSERT INTO clinic_events (
            event_id, event_type, event_time, ingested_at,
            patient_id, visit_id, department, room_id, doctor_id,
            kiosk_id, priority, status, prescription_issued, outcome, payload
        )
        VALUES %s
        ON CONFLICT (event_id) DO NOTHING
        """,
        values,
        template="(%s::uuid, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)",
        page_size=200,
    )
    return len(values)


def _upsert_room_status(cur: PgCursor, rows: list[dict[str, Any]]) -> int:
    """Upsert latest room state from ROOM_STATUS and CONSULT_START/CONSULT_END events.

    Explicit ROOM_STATUS events take precedence over inferred transitions when
    timestamps are identical. PostgreSQL guards against older out-of-order
    events overwriting newer room_status.last_event_time rows.
    """
    latest_by_room: dict[str, tuple[datetime, int, tuple[Any, ...]]] = {}

    for row in rows:
        room_id = row["room_id"]
        department = row["department"]
        event_type = row["event_type"]
        if not room_id or not department:
            continue

        if event_type == "ROOM_STATUS":
            status = row["status"]
            if status not in VALID_ROOM_STATUSES:
                continue
            doctor_id = row["doctor_id"]
            current_visit_id = row["visit_id"] if status == "OCCUPIED" else None
            source_priority = 2
        elif event_type == "CONSULT_START":
            status = "OCCUPIED"
            doctor_id = row["doctor_id"]
            current_visit_id = row["visit_id"]
            source_priority = 1
        elif event_type == "CONSULT_END":
            status = "CLEANING"
            doctor_id = None
            current_visit_id = None
            source_priority = 1
        else:
            continue

        candidate_key = (row["event_time"], source_priority)
        existing = latest_by_room.get(room_id)
        if existing is None or candidate_key >= (existing[0], existing[1]):
            latest_by_room[room_id] = (
                row["event_time"],
                source_priority,
                (
                    room_id,
                    department,
                    status,
                    doctor_id,
                    current_visit_id,
                    row["event_id"],
                    row["event_time"],
                ),
            )

    if not latest_by_room:
        return 0

    values = [entry[2] for entry in latest_by_room.values()]
    execute_values(
        cur,
        """
        INSERT INTO room_status (
            room_id, department, status, doctor_id, current_visit_id,
            last_event_id, last_event_time, updated_at
        )
        VALUES %s
        ON CONFLICT (room_id) DO UPDATE SET
            department       = EXCLUDED.department,
            status           = EXCLUDED.status,
            doctor_id        = EXCLUDED.doctor_id,
            current_visit_id = EXCLUDED.current_visit_id,
            last_event_id    = EXCLUDED.last_event_id,
            last_event_time  = EXCLUDED.last_event_time,
            updated_at       = NOW()
        WHERE room_status.last_event_time <= EXCLUDED.last_event_time
        """,
        values,
        template="(%s, %s, %s, %s, %s, %s::uuid, %s, NOW())",
        page_size=100,
    )
    return len(values)


def _upsert_active_clinic_queue(cur: PgCursor, rows: list[dict[str, Any]]) -> int:
    """Fold visit lifecycle events in-batch and upsert monotonically into active_clinic_queue."""
    visits: dict[str, dict[str, Any]] = {}

    for row in rows:
        event_type = row["event_type"]
        if event_type not in ("CHECK_IN", "CONSULT_START", "CONSULT_END"):
            continue
        visit_id = row["visit_id"]
        patient_id = row["patient_id"]
        department = row["department"]
        if not visit_id or not patient_id or not department:
            continue

        rec = visits.get(visit_id)
        if rec is None:
            rec = {
                "visit_id": visit_id,
                "patient_id": patient_id,
                "department": department,
                "priority": "NORMAL",
                "status": "WAITING",
                "room_id": None,
                "doctor_id": None,
                "check_in_time": None,
                "consult_start_time": None,
                "consult_end_time": None,
                "last_event_time": row["event_time"],
            }
            visits[visit_id] = rec

        if row["event_time"] > rec["last_event_time"]:
            rec["last_event_time"] = row["event_time"]
        if row["room_id"]:
            rec["room_id"] = row["room_id"]
        if row["doctor_id"]:
            rec["doctor_id"] = row["doctor_id"]

        if event_type == "CHECK_IN":
            if rec["check_in_time"] is None or row["event_time"] < rec["check_in_time"]:
                rec["check_in_time"] = row["event_time"]
            if row["priority"] in VALID_PRIORITIES:
                rec["priority"] = row["priority"]
            target_status = "WAITING"
        elif event_type == "CONSULT_START":
            if (
                rec["consult_start_time"] is None
                or row["event_time"] < rec["consult_start_time"]
            ):
                rec["consult_start_time"] = row["event_time"]
            target_status = "IN_CONSULT"
        else:  # CONSULT_END
            if (
                rec["consult_end_time"] is None
                or row["event_time"] > rec["consult_end_time"]
            ):
                rec["consult_end_time"] = row["event_time"]
            target_status = "COMPLETED"

        if VISIT_STATUS_RANK[target_status] > VISIT_STATUS_RANK[rec["status"]]:
            rec["status"] = target_status

    if not visits:
        return 0

    values = []
    for rec in visits.values():
        wait_seconds: Optional[float] = None
        if rec["check_in_time"] is not None and rec["consult_start_time"] is not None:
            wait_seconds = max(
                0.0,
                (rec["consult_start_time"] - rec["check_in_time"]).total_seconds(),
            )
        consult_seconds: Optional[float] = None
        if (
            rec["consult_start_time"] is not None
            and rec["consult_end_time"] is not None
        ):
            consult_seconds = max(
                0.0,
                (rec["consult_end_time"] - rec["consult_start_time"]).total_seconds(),
            )

        values.append(
            (
                rec["visit_id"],
                rec["patient_id"],
                rec["department"],
                rec["priority"],
                rec["status"],
                rec["room_id"],
                rec["doctor_id"],
                rec["check_in_time"],
                rec["consult_start_time"],
                rec["consult_end_time"],
                wait_seconds,
                consult_seconds,
                rec["last_event_time"],
            )
        )

    execute_values(
        cur,
        """
        INSERT INTO active_clinic_queue (
            visit_id, patient_id, department, priority, status,
            room_id, doctor_id,
            check_in_time, consult_start_time, consult_end_time,
            wait_seconds, consult_seconds,
            last_event_time, updated_at
        )
        VALUES %s
        ON CONFLICT (visit_id) DO UPDATE SET
            patient_id         = COALESCE(EXCLUDED.patient_id, active_clinic_queue.patient_id),
            department         = COALESCE(EXCLUDED.department, active_clinic_queue.department),
            priority           = CASE
                                    WHEN EXCLUDED.check_in_time IS NOT NULL THEN EXCLUDED.priority
                                    ELSE active_clinic_queue.priority
                                 END,
            status             = CASE
                                    WHEN GREATEST(
                                        CASE active_clinic_queue.status WHEN 'COMPLETED' THEN 3 WHEN 'IN_CONSULT' THEN 2 ELSE 1 END,
                                        CASE EXCLUDED.status            WHEN 'COMPLETED' THEN 3 WHEN 'IN_CONSULT' THEN 2 ELSE 1 END
                                    ) = 3 THEN 'COMPLETED'
                                    WHEN GREATEST(
                                        CASE active_clinic_queue.status WHEN 'COMPLETED' THEN 3 WHEN 'IN_CONSULT' THEN 2 ELSE 1 END,
                                        CASE EXCLUDED.status            WHEN 'COMPLETED' THEN 3 WHEN 'IN_CONSULT' THEN 2 ELSE 1 END
                                    ) = 2 THEN 'IN_CONSULT'
                                    ELSE 'WAITING'
                                 END,
            room_id            = COALESCE(EXCLUDED.room_id, active_clinic_queue.room_id),
            doctor_id          = COALESCE(EXCLUDED.doctor_id, active_clinic_queue.doctor_id),
            check_in_time      = LEAST(active_clinic_queue.check_in_time, EXCLUDED.check_in_time),
            consult_start_time = LEAST(active_clinic_queue.consult_start_time, EXCLUDED.consult_start_time),
            consult_end_time   = GREATEST(active_clinic_queue.consult_end_time, EXCLUDED.consult_end_time),
            wait_seconds       = CASE
                                    WHEN LEAST(active_clinic_queue.check_in_time, EXCLUDED.check_in_time) IS NOT NULL
                                     AND LEAST(active_clinic_queue.consult_start_time, EXCLUDED.consult_start_time) IS NOT NULL
                                    THEN GREATEST(
                                        0.0,
                                        EXTRACT(EPOCH FROM (
                                            LEAST(active_clinic_queue.consult_start_time, EXCLUDED.consult_start_time)
                                            - LEAST(active_clinic_queue.check_in_time, EXCLUDED.check_in_time)
                                        ))
                                    )
                                    ELSE COALESCE(active_clinic_queue.wait_seconds, EXCLUDED.wait_seconds)
                                 END,
            consult_seconds    = CASE
                                    WHEN LEAST(active_clinic_queue.consult_start_time, EXCLUDED.consult_start_time) IS NOT NULL
                                     AND GREATEST(active_clinic_queue.consult_end_time, EXCLUDED.consult_end_time) IS NOT NULL
                                    THEN GREATEST(
                                        0.0,
                                        EXTRACT(EPOCH FROM (
                                            GREATEST(active_clinic_queue.consult_end_time, EXCLUDED.consult_end_time)
                                            - LEAST(active_clinic_queue.consult_start_time, EXCLUDED.consult_start_time)
                                        ))
                                    )
                                    ELSE COALESCE(active_clinic_queue.consult_seconds, EXCLUDED.consult_seconds)
                                 END,
            last_event_time    = GREATEST(active_clinic_queue.last_event_time, EXCLUDED.last_event_time),
            updated_at         = NOW()
        """,
        values,
        template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())",
        page_size=200,
    )
    return len(values)


def build_clinic_windowed_metrics_stream(
    spark: SparkSession, config: AppConfig
) -> DataFrame:
    """Build Spark Structured Streaming 1-minute tumbling-window clinic KPIs.

    Uses a lean 2-way watermarked stream-stream inner join keyed by (visit_id, stage)
    so `wait_seconds` (CHECK_IN -> CONSULT_START) emits as soon as consultation
    begins without waiting for CONSULT_END, and `consult_seconds`
    (CONSULT_START -> CONSULT_END) emits as soon as consultation finishes.
    """
    starts_stream = (
        read_kafka_json_stream(
            spark=spark,
            topic=config.clinic_clean_topic,
            schema=CLINIC_CLEAN_EVENT_SCHEMA,
            config=config,
            allowed_event_types=("CHECK_IN", "CONSULT_START"),
        )
        .filter(F.col("visit_id").isNotNull() & F.col("department").isNotNull())
        .select(
            F.col("visit_id"),
            F.when(F.col("event_type") == "CHECK_IN", F.lit("WAIT"))
            .otherwise(F.lit("CONSULT"))
            .alias("stage"),
            F.col("event_time").alias("start_time"),
        )
        .withWatermark("start_time", METRIC_WATERMARK_DELAY)
    )

    ends_stream = (
        read_kafka_json_stream(
            spark=spark,
            topic=config.clinic_clean_topic,
            schema=CLINIC_CLEAN_EVENT_SCHEMA,
            config=config,
            allowed_event_types=("CONSULT_START", "CONSULT_END"),
        )
        .filter(F.col("visit_id").isNotNull() & F.col("department").isNotNull())
        .select(
            F.col("visit_id"),
            F.col("department"),
            F.when(F.col("event_type") == "CONSULT_START", F.lit("WAIT"))
            .otherwise(F.lit("CONSULT"))
            .alias("stage"),
            F.col("event_time").alias("end_time"),
        )
        .withWatermark("end_time", METRIC_WATERMARK_DELAY)
    )

    join_time_bound = f"INTERVAL {config.spark_join_bound_seconds} SECONDS"
    paired = (
        starts_stream.alias("s")
        .join(
            ends_stream.alias("e"),
            F.expr(
                "s.visit_id = e.visit_id "
                "AND s.stage = e.stage "
                "AND e.end_time >= s.start_time "
                f"AND e.end_time <= s.start_time + {join_time_bound}"
            ),
            how="inner",
        )
        .select(
            F.col("e.department").alias("department"),
            F.col("e.stage").alias("stage"),
            F.col("e.end_time").alias("event_time"),
            F.greatest(
                F.lit(0.0),
                F.col("e.end_time").cast("double") - F.col("s.start_time").cast("double"),
            ).alias("duration_seconds"),
        )
    )

    # Watermark propagates automatically from `e.end_time` through the inner join
    return (
        paired.groupBy(
            F.window(F.col("event_time"), "1 minute"),
            F.col("department"),
        )
        .agg(
            F.avg(
                F.when(F.col("stage") == "WAIT", F.col("duration_seconds"))
            ).alias("avg_wait_seconds"),
            F.avg(
                F.when(F.col("stage") == "CONSULT", F.col("duration_seconds"))
            ).alias("avg_consult_seconds"),
            F.sum(
                F.when(F.col("stage") == "CONSULT", F.lit(1)).otherwise(F.lit(0))
            )
            .cast("int")
            .alias("completed_consults"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("department"),
            F.col("avg_wait_seconds"),
            F.col("avg_consult_seconds"),
            F.col("completed_consults"),
        )
    )


def process_clinic_metrics_batch(
    batch_df: DataFrame, batch_id: int, config: AppConfig
) -> None:
    """Upsert Spark-computed 1-minute tumbling-window KPIs into clinic_metrics."""
    rows = batch_df.collect()
    if not rows:
        return

    parsed_metrics: list[tuple[datetime, datetime, str, Optional[float], Optional[float], int]] = []
    skipped = 0
    for r in rows:
        ws = ensure_utc(r["window_start"])
        we = ensure_utc(r["window_end"])
        dept = r["department"]
        if ws is None or we is None or not dept:
            skipped += 1
            continue
        avg_wait = float(r["avg_wait_seconds"]) if r["avg_wait_seconds"] is not None else None
        avg_consult = (
            float(r["avg_consult_seconds"])
            if r["avg_consult_seconds"] is not None
            else None
        )
        completed = int(r["completed_consults"] or 0)
        parsed_metrics.append((ws, we, dept, avg_wait, avg_consult, completed))

    if skipped > 0:
        logger.warning(
            "[clinic-metrics batch=%d] skipped %d malformed/incomplete window row(s)",
            batch_id,
            skipped,
        )
    if not parsed_metrics:
        return

    distinct_window_ends = sorted({item[1] for item in parsed_metrics})

    def _write(_conn: Any, cur: PgCursor) -> int:
        # Compute accurate point-in-time waiting counts as of each closed window's window_end
        cur.execute(
            """
            SELECT
                w.window_end,
                q.department,
                COUNT(*)::INTEGER AS waiting_count
            FROM unnest(%s::timestamptz[]) AS w(window_end)
            JOIN active_clinic_queue q
              ON q.check_in_time IS NOT NULL
             AND q.check_in_time <= w.window_end
             AND (q.consult_start_time IS NULL OR q.consult_start_time > w.window_end)
             AND (q.consult_end_time IS NULL OR q.consult_end_time > w.window_end)
            GROUP BY w.window_end, q.department
            """,
            (distinct_window_ends,),
        )
        waiting_by_win_dept = {
            (ensure_utc(win_end), dept): int(cnt)
            for win_end, dept, cnt in cur.fetchall()
        }

        values = [
            (
                ws,
                we,
                dept,
                avg_wait,
                avg_consult,
                completed,
                waiting_by_win_dept.get((we, dept), 0),
            )
            for ws, we, dept, avg_wait, avg_consult, completed in parsed_metrics
        ]

        execute_values(
            cur,
            """
            INSERT INTO clinic_metrics (
                window_start, window_end, department,
                avg_wait_seconds, avg_consult_seconds,
                completed_consults, current_waiting_count, updated_at
            )
            VALUES %s
            ON CONFLICT (window_start, window_end, department) DO UPDATE SET
                avg_wait_seconds      = COALESCE(EXCLUDED.avg_wait_seconds, clinic_metrics.avg_wait_seconds),
                avg_consult_seconds   = COALESCE(EXCLUDED.avg_consult_seconds, clinic_metrics.avg_consult_seconds),
                completed_consults    = EXCLUDED.completed_consults,
                current_waiting_count = EXCLUDED.current_waiting_count,
                updated_at            = NOW()
            """,
            values,
            template="(%s, %s, %s, %s, %s, %s, %s, NOW())",
            page_size=100,
        )
        return len(values)

    upserted = execute_in_transaction(config, _write)
    logger.info(
        "[clinic-metrics batch=%d] upserted_windows=%d",
        batch_id,
        upserted,
    )


def evaluate_clinic_alerts_in_tx(cur: PgCursor, config: AppConfig) -> tuple[int, int]:
    """Evaluate and upsert/auto-resolve clinic operational alerts inside a transaction.

    Uses a transaction-scoped PostgreSQL advisory lock so concurrent invocations
    from Spark `foreachBatch` and the 5-second background sweeper never race.
    """
    cur.execute("SELECT pg_advisory_xact_lock(%s)", (CLINIC_ALERT_LOCK_ID,))

    # 1. Still-waiting patient delay alerts (WAITING patients breaching wait threshold NOW)
    wait_threshold = config.clinic_wait_alert_seconds
    cur.execute(
        """
        SELECT
            visit_id,
            patient_id,
            department,
            priority,
            EXTRACT(EPOCH FROM (NOW() - check_in_time)) AS current_wait_seconds
        FROM active_clinic_queue
        WHERE status = 'WAITING'
          AND check_in_time IS NOT NULL
          AND EXTRACT(EPOCH FROM (NOW() - check_in_time)) >= %s
        """,
        (wait_threshold,),
    )
    breaching_waits = cur.fetchall()
    active_wait_keys: list[str] = []
    for visit_id, patient_id, department, priority, wait_sec in breaching_waits:
        wait_val = round(float(wait_sec), 1)
        alert_key = f"CLINIC_WAIT:{visit_id}"
        active_wait_keys.append(alert_key)
        severity = (
            "CRITICAL"
            if wait_val >= wait_threshold * 2.0 or priority == "CRITICAL"
            else "WARNING"
        )
        upsert_active_alert(
            cur,
            alert_key=alert_key,
            source_domain="CLINIC",
            alert_type="CLINIC_PATIENT_WAIT_DELAY",
            severity=severity,
            entity_id=visit_id,
            department=department,
            threshold_value=wait_threshold,
            actual_value=wait_val,
            message=(
                f"Patient {patient_id} ({visit_id}, {priority}) in {department} "
                f"still waiting for {wait_val:.1f}s (threshold: {wait_threshold:.1f}s)"
            ),
        )
    resolved_waits = resolve_stale_alerts(
        cur,
        source_domain="CLINIC",
        alert_type="CLINIC_PATIENT_WAIT_DELAY",
        active_alert_keys=active_wait_keys,
    )

    # 2. High department waiting queue alerts
    queue_threshold = config.clinic_dept_queue_alert_threshold
    cur.execute(
        """
        SELECT department, COUNT(*)::INTEGER AS waiting_count
        FROM active_clinic_queue
        WHERE status = 'WAITING'
        GROUP BY department
        HAVING COUNT(*) >= %s
        """,
        (queue_threshold,),
    )
    breaching_depts = cur.fetchall()
    active_dept_keys: list[str] = []
    for department, waiting_count in breaching_depts:
        alert_key = f"CLINIC_DEPT_QUEUE:{department}"
        active_dept_keys.append(alert_key)
        severity = (
            "CRITICAL" if waiting_count >= queue_threshold * 2 else "WARNING"
        )
        upsert_active_alert(
            cur,
            alert_key=alert_key,
            source_domain="CLINIC",
            alert_type="CLINIC_DEPT_QUEUE_HIGH",
            severity=severity,
            entity_id=department,
            department=department,
            threshold_value=float(queue_threshold),
            actual_value=float(waiting_count),
            message=(
                f"Department {department} has {waiting_count} waiting patients "
                f"(threshold: {queue_threshold})"
            ),
        )
    resolved_depts = resolve_stale_alerts(
        cur,
        source_domain="CLINIC",
        alert_type="CLINIC_DEPT_QUEUE_HIGH",
        active_alert_keys=active_dept_keys,
    )

    return len(active_wait_keys) + len(active_dept_keys), resolved_waits + resolved_depts


def run_clinic_alert_sweep(config: AppConfig) -> None:
    """Standalone idempotent alert sweep invoked by the 5-second background thread."""
    active_cnt, resolved_cnt = execute_in_transaction(
        config,
        lambda _conn, cur: evaluate_clinic_alerts_in_tx(cur, config),
    )
    if active_cnt > 0 or resolved_cnt > 0:
        logger.info(
            "[clinic-sweep] active_alerts=%d auto_resolved=%d",
            active_cnt,
            resolved_cnt,
        )


def process_clinic_batch(batch_df: DataFrame, batch_id: int, config: AppConfig) -> None:
    """Spark foreachBatch sink for cleaned clinic events, live state, and alerts."""
    raw_rows = batch_df.collect()
    if not raw_rows:
        return

    parsed_rows: list[dict[str, Any]] = []
    skipped = 0
    for r in raw_rows:
        event_id = valid_uuid(r["event_id"])
        event_time = ensure_utc(r["event_time"])
        ingested_at = ensure_utc(r["ingested_at"]) or datetime.now(timezone.utc)
        department = r["department"]
        if not event_id or event_time is None or not department:
            skipped += 1
            continue
        parsed_rows.append(
            {
                "event_id": event_id,
                "event_type": r["event_type"],
                "event_time": event_time,
                "ingested_at": ingested_at,
                "patient_id": r["patient_id"],
                "visit_id": r["visit_id"],
                "department": department,
                "room_id": r["room_id"],
                "doctor_id": r["doctor_id"],
                "kiosk_id": r["kiosk_id"],
                "priority": r["priority"],
                "status": r["status"],
                "prescription_issued": r["prescription_issued"],
                "outcome": r["outcome"],
                "payload": r["payload"],
                "kafka_offset": int(r["kafka_offset"]),
            }
        )

    if skipped > 0:
        logger.warning(
            "[clinic-events batch=%d] skipped %d malformed/incomplete row(s)",
            batch_id,
            skipped,
        )
    if not parsed_rows:
        return

    parsed_rows.sort(key=lambda row: (row["event_time"], row["kafka_offset"]))

    def _write(_conn: Any, cur: PgCursor) -> tuple[int, int, int, int, int]:
        ev_cnt = _upsert_clinic_events(cur, parsed_rows)
        room_cnt = _upsert_room_status(cur, parsed_rows)
        queue_cnt = _upsert_active_clinic_queue(cur, parsed_rows)
        active_alerts, resolved_alerts = evaluate_clinic_alerts_in_tx(cur, config)
        return ev_cnt, room_cnt, queue_cnt, active_alerts, resolved_alerts

    ev_cnt, room_cnt, queue_cnt, active_alerts, resolved_alerts = execute_in_transaction(
        config, _write
    )

    logger.info(
        "[clinic-events batch=%d] events=%d rooms=%d visits=%d active_alerts=%d resolved=%d",
        batch_id,
        ev_cnt,
        room_cnt,
        queue_cnt,
        active_alerts,
        resolved_alerts,
    )


def main() -> None:
    config = load_config()
    logger.info(
        "Starting Clinic Streaming Job (topic=%s, ui_port=%d, join_bound=%ds, wait_threshold=%.1fs, dept_queue_threshold=%d)",
        config.clinic_clean_topic,
        config.clinic_ui_port,
        config.spark_join_bound_seconds,
        config.clinic_wait_alert_seconds,
        config.clinic_dept_queue_alert_threshold,
    )

    run_dual_streaming_job(
        job_label="Clinic Streaming Job",
        app_name="ClinicQueueStreaming",
        ui_port=config.clinic_ui_port,
        config=config,
        events_query_name="clinic_events_and_state",
        metrics_query_name="clinic_1m_windowed_metrics",
        events_checkpoint_subpath="clinic_job/events",
        metrics_checkpoint_subpath="clinic_job/metrics",
        build_events_stream=lambda spark, cfg: read_kafka_json_stream(
            spark=spark,
            topic=cfg.clinic_clean_topic,
            schema=CLINIC_CLEAN_EVENT_SCHEMA,
            config=cfg,
            allowed_event_types=CLINIC_ALLOWED_EVENT_TYPES,
        ),
        build_metrics_stream=build_clinic_windowed_metrics_stream,
        process_events_batch=process_clinic_batch,
        process_metrics_batch=process_clinic_metrics_batch,
        sweeper_name="clinic",
        sweep_fn=run_clinic_alert_sweep,
        job_logger=logger,
    )


if __name__ == "__main__":
    main()
    sys.exit(0)
