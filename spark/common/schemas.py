"""Explicit PySpark StructType schemas for cleaned Kafka topics.

Field names and types strictly match `database/events.md` and `database/init/01_schema.sql`.
Timestamps are parsed as strings first and converted to UTC TimestampType via
`pyspark.sql.functions.to_timestamp` for null-safe ISO-8601 handling.
"""

from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# Unified schema for `clinic-events-clean` (CHECK_IN, CONSULT_START, CONSULT_END, ROOM_STATUS)
CLINIC_CLEAN_EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_time", StringType(), True),
        StructField("ingested_at", StringType(), True),
        StructField("patient_id", StringType(), True),
        StructField("visit_id", StringType(), True),
        StructField("department", StringType(), True),
        StructField("room_id", StringType(), True),
        StructField("doctor_id", StringType(), True),
        StructField("kiosk_id", StringType(), True),
        StructField("priority", StringType(), True),
        StructField("status", StringType(), True),
        StructField("prescription_issued", BooleanType(), True),
        StructField("outcome", StringType(), True),
    ]
)

# Unified schema for `pharmacy-events-clean` (RX_RECEIVED, DISPENSE_START, DISPENSED)
PHARMACY_CLEAN_EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_time", StringType(), True),
        StructField("ingested_at", StringType(), True),
        StructField("prescription_id", StringType(), True),
        StructField("patient_id", StringType(), True),
        StructField("visit_id", StringType(), True),
        StructField("department", StringType(), True),
        StructField("counter_id", StringType(), True),
        StructField("pharmacist_id", StringType(), True),
        StructField("priority", StringType(), True),
        StructField("item_count", IntegerType(), True),
    ]
)

CLINIC_ALLOWED_EVENT_TYPES = ("CHECK_IN", "CONSULT_START", "CONSULT_END", "ROOM_STATUS")
PHARMACY_ALLOWED_EVENT_TYPES = ("RX_RECEIVED", "DISPENSE_START", "DISPENSED")
VALID_PRIORITIES = frozenset({"NORMAL", "URGENT", "CRITICAL"})
