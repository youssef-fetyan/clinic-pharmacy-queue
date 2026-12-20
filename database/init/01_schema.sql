-- ============================================================================
-- Project 17: Real-time Outpatient Clinic & Pharmacy Queue
-- PostgreSQL 16 Idempotent Schema Definition (01_schema.sql)
-- ============================================================================
-- Safe to run on fresh initialization (/docker-entrypoint-initdb.d) or
-- re-run against an existing clinic_queue database.
-- All tables are designed for idempotent Spark foreachBatch upserts (ON CONFLICT).
-- ============================================================================

BEGIN;

-- ----------------------------------------------------------------------------
-- 1. Cleaned Event Logs (Append-Only, Deduplicated by event_id)
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS clinic_events (
    event_id            UUID PRIMARY KEY,
    event_type          VARCHAR(32) NOT NULL
                        CHECK (event_type IN ('CHECK_IN', 'CONSULT_START', 'CONSULT_END', 'ROOM_STATUS')),
    event_time          TIMESTAMPTZ NOT NULL,
    ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    patient_id          VARCHAR(64),
    visit_id            VARCHAR(64),
    department          VARCHAR(64) NOT NULL,
    room_id             VARCHAR(64),
    doctor_id           VARCHAR(64),
    kiosk_id            VARCHAR(64),
    priority            VARCHAR(16)
                        CHECK (priority IS NULL OR priority IN ('NORMAL', 'URGENT', 'CRITICAL')),
    status              VARCHAR(32)
                        CHECK (status IS NULL OR status IN ('AVAILABLE', 'OCCUPIED', 'CLEANING', 'OUT_OF_SERVICE')),
    prescription_issued BOOLEAN,
    outcome             VARCHAR(32)
                        CHECK (outcome IS NULL OR outcome IN ('COMPLETED', 'REFERRED', 'FOLLOW_UP')),
    payload             JSONB
);

CREATE INDEX IF NOT EXISTS idx_clinic_events_time
    ON clinic_events (event_time DESC);

CREATE INDEX IF NOT EXISTS idx_clinic_events_visit
    ON clinic_events (visit_id, event_time)
    WHERE visit_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_clinic_events_dept_type_time
    ON clinic_events (department, event_type, event_time DESC);

CREATE INDEX IF NOT EXISTS idx_clinic_events_dept_time
    ON clinic_events (department, event_time DESC, ingested_at DESC);

CREATE INDEX IF NOT EXISTS idx_clinic_events_room_time
    ON clinic_events (room_id, event_time DESC)
    WHERE room_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_clinic_events_ingested
    ON clinic_events (ingested_at DESC);


CREATE TABLE IF NOT EXISTS pharmacy_events (
    event_id            UUID PRIMARY KEY,
    event_type          VARCHAR(32) NOT NULL
                        CHECK (event_type IN ('RX_RECEIVED', 'DISPENSE_START', 'DISPENSED')),
    event_time          TIMESTAMPTZ NOT NULL,
    ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    prescription_id     VARCHAR(64) NOT NULL,
    patient_id          VARCHAR(64) NOT NULL,
    visit_id            VARCHAR(64) NOT NULL,
    department          VARCHAR(64),
    counter_id          VARCHAR(64) NOT NULL,
    pharmacist_id       VARCHAR(64),
    priority            VARCHAR(16)
                        CHECK (priority IS NULL OR priority IN ('NORMAL', 'URGENT', 'CRITICAL')),
    item_count          INTEGER
                        CHECK (item_count IS NULL OR item_count >= 1),
    payload             JSONB
);

CREATE INDEX IF NOT EXISTS idx_pharmacy_events_time
    ON pharmacy_events (event_time DESC);

CREATE INDEX IF NOT EXISTS idx_pharmacy_events_rx
    ON pharmacy_events (prescription_id, event_time);

CREATE INDEX IF NOT EXISTS idx_pharmacy_events_counter_type_time
    ON pharmacy_events (counter_id, event_type, event_time DESC);

CREATE INDEX IF NOT EXISTS idx_pharmacy_events_counter_time
    ON pharmacy_events (counter_id, event_time DESC, ingested_at DESC);

CREATE INDEX IF NOT EXISTS idx_pharmacy_events_dept_time
    ON pharmacy_events (department, event_time DESC, ingested_at DESC)
    WHERE department IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_pharmacy_events_ingested
    ON pharmacy_events (ingested_at DESC);


-- ----------------------------------------------------------------------------
-- 2. Live Operational State Tables (Upserted by Entity PK)
-- ----------------------------------------------------------------------------

-- Tracks each outpatient visit across WAITING -> IN_CONSULT -> COMPLETED.
-- Retaining COMPLETED rows prevents replayed CHECK_IN events from resurrecting
-- finished visits, while partial indexes keep real-time "still waiting" scans fast.
CREATE TABLE IF NOT EXISTS active_clinic_queue (
    visit_id            VARCHAR(64) PRIMARY KEY,
    patient_id          VARCHAR(64) NOT NULL,
    department          VARCHAR(64) NOT NULL,
    priority            VARCHAR(16) NOT NULL DEFAULT 'NORMAL'
                        CHECK (priority IN ('NORMAL', 'URGENT', 'CRITICAL')),
    status              VARCHAR(24) NOT NULL DEFAULT 'WAITING'
                        CHECK (status IN ('WAITING', 'IN_CONSULT', 'COMPLETED')),
    room_id             VARCHAR(64),
    doctor_id           VARCHAR(64),
    check_in_time       TIMESTAMPTZ,
    consult_start_time  TIMESTAMPTZ,
    consult_end_time    TIMESTAMPTZ,
    wait_seconds        DOUBLE PRECISION CHECK (wait_seconds IS NULL OR wait_seconds >= 0),
    consult_seconds     DOUBLE PRECISION CHECK (consult_seconds IS NULL OR consult_seconds >= 0),
    last_event_time     TIMESTAMPTZ NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_active_clinic_queue_waiting
    ON active_clinic_queue (department, check_in_time)
    WHERE status = 'WAITING';

CREATE INDEX IF NOT EXISTS idx_active_clinic_queue_live
    ON active_clinic_queue (status, department, check_in_time)
    WHERE status IN ('WAITING', 'IN_CONSULT');


-- Tracks each pharmacy prescription across WAITING -> DISPENSING -> DISPENSED.
-- Enables real-time pickup/queue delay alerts while prescriptions are still waiting.
CREATE TABLE IF NOT EXISTS active_pharmacy_queue (
    prescription_id     VARCHAR(64) PRIMARY KEY,
    patient_id          VARCHAR(64) NOT NULL,
    visit_id            VARCHAR(64) NOT NULL,
    department          VARCHAR(64),
    counter_id          VARCHAR(64) NOT NULL,
    pharmacist_id       VARCHAR(64),
    priority            VARCHAR(16) NOT NULL DEFAULT 'NORMAL'
                        CHECK (priority IN ('NORMAL', 'URGENT', 'CRITICAL')),
    item_count          INTEGER CHECK (item_count IS NULL OR item_count >= 1),
    status              VARCHAR(24) NOT NULL DEFAULT 'WAITING'
                        CHECK (status IN ('WAITING', 'DISPENSING', 'DISPENSED')),
    rx_received_time    TIMESTAMPTZ,
    dispense_start_time TIMESTAMPTZ,
    dispensed_time      TIMESTAMPTZ,
    wait_seconds        DOUBLE PRECISION CHECK (wait_seconds IS NULL OR wait_seconds >= 0),
    turnaround_seconds  DOUBLE PRECISION CHECK (turnaround_seconds IS NULL OR turnaround_seconds >= 0),
    last_event_time     TIMESTAMPTZ NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_active_pharmacy_queue_waiting
    ON active_pharmacy_queue (counter_id, rx_received_time)
    WHERE status = 'WAITING';

CREATE INDEX IF NOT EXISTS idx_active_pharmacy_queue_live
    ON active_pharmacy_queue (status, counter_id, rx_received_time)
    WHERE status IN ('WAITING', 'DISPENSING');

CREATE INDEX IF NOT EXISTS idx_active_pharmacy_queue_dept_live
    ON active_pharmacy_queue (department, counter_id)
    WHERE status IN ('WAITING', 'DISPENSING');


-- Latest live state of each consultation room.
-- Upserts should guard with: WHERE room_status.last_event_time <= EXCLUDED.last_event_time
CREATE TABLE IF NOT EXISTS room_status (
    room_id             VARCHAR(64) PRIMARY KEY,
    department          VARCHAR(64) NOT NULL,
    status              VARCHAR(32) NOT NULL
                        CHECK (status IN ('AVAILABLE', 'OCCUPIED', 'CLEANING', 'OUT_OF_SERVICE')),
    doctor_id           VARCHAR(64),
    current_visit_id    VARCHAR(64),
    last_event_id       UUID,
    last_event_time     TIMESTAMPTZ NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_room_status_dept_status
    ON room_status (department, status);


-- ----------------------------------------------------------------------------
-- 3. Windowed KPI Metric Tables (Upserted by Window + Dimension Key)
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS clinic_metrics (
    window_start            TIMESTAMPTZ NOT NULL,
    window_end              TIMESTAMPTZ NOT NULL,
    department              VARCHAR(64) NOT NULL,
    avg_wait_seconds        DOUBLE PRECISION CHECK (avg_wait_seconds IS NULL OR avg_wait_seconds >= 0),
    avg_consult_seconds     DOUBLE PRECISION CHECK (avg_consult_seconds IS NULL OR avg_consult_seconds >= 0),
    completed_consults      INTEGER NOT NULL DEFAULT 0 CHECK (completed_consults >= 0),
    current_waiting_count   INTEGER NOT NULL DEFAULT 0 CHECK (current_waiting_count >= 0),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, window_end, department),
    CHECK (window_end > window_start)
);

CREATE INDEX IF NOT EXISTS idx_clinic_metrics_dept_window
    ON clinic_metrics (department, window_start DESC);

CREATE INDEX IF NOT EXISTS idx_clinic_metrics_window_end
    ON clinic_metrics (window_end DESC);


-- Use counter_id = 'ALL' for overall pharmacy rollups alongside per-counter rows.
CREATE TABLE IF NOT EXISTS pharmacy_metrics (
    window_start            TIMESTAMPTZ NOT NULL,
    window_end              TIMESTAMPTZ NOT NULL,
    counter_id              VARCHAR(64) NOT NULL,
    avg_wait_seconds        DOUBLE PRECISION CHECK (avg_wait_seconds IS NULL OR avg_wait_seconds >= 0),
    avg_turnaround_seconds  DOUBLE PRECISION CHECK (avg_turnaround_seconds IS NULL OR avg_turnaround_seconds >= 0),
    dispensed_count         INTEGER NOT NULL DEFAULT 0 CHECK (dispensed_count >= 0),
    current_queue_length    INTEGER NOT NULL DEFAULT 0 CHECK (current_queue_length >= 0),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, window_end, counter_id),
    CHECK (window_end > window_start)
);

CREATE INDEX IF NOT EXISTS idx_pharmacy_metrics_counter_window
    ON pharmacy_metrics (counter_id, window_start DESC);

CREATE INDEX IF NOT EXISTS idx_pharmacy_metrics_window_end
    ON pharmacy_metrics (window_end DESC);


-- ----------------------------------------------------------------------------
-- 4. Deduplicated Operational Alerts (Upserted by alert_key)
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS operational_alerts (
    alert_id            BIGSERIAL PRIMARY KEY,
    alert_key           VARCHAR(255) NOT NULL UNIQUE,
    source_domain       VARCHAR(32) NOT NULL
                        CHECK (source_domain IN ('CLINIC', 'PHARMACY')),
    alert_type          VARCHAR(64) NOT NULL,
    severity            VARCHAR(16) NOT NULL
                        CHECK (severity IN ('INFO', 'WARNING', 'CRITICAL')),
    entity_id           VARCHAR(128) NOT NULL,
    department          VARCHAR(64),
    threshold_value     DOUBLE PRECISION NOT NULL,
    actual_value        DOUBLE PRECISION NOT NULL,
    message             TEXT NOT NULL,
    triggered_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at         TIMESTAMPTZ,
    is_active           BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_operational_alerts_active
    ON operational_alerts (source_domain, severity, triggered_at DESC)
    WHERE is_active = TRUE;

CREATE INDEX IF NOT EXISTS idx_operational_alerts_entity
    ON operational_alerts (entity_id, is_active);

CREATE INDEX IF NOT EXISTS idx_operational_alerts_triggered
    ON operational_alerts (triggered_at DESC);

CREATE INDEX IF NOT EXISTS idx_operational_alerts_resolved
    ON operational_alerts (resolved_at DESC)
    WHERE is_active = FALSE;

CREATE INDEX IF NOT EXISTS idx_operational_alerts_dept_active
    ON operational_alerts (source_domain, department, is_active);

COMMIT;
