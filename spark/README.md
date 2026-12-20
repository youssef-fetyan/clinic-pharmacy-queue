# Apache Spark Structured Streaming — Clinic & Pharmacy Queue Processing

This directory implements **Phase 4** of **Project 17: Real-time Outpatient Clinic & Pharmacy Queue**. Two concurrent PySpark Structured Streaming jobs consume cleaned Kafka topics validated by Apache NiFi (`clinic-events-clean` and `pharmacy-events-clean`), maintain real-time operational state and 1-minute tumbling-window KPIs in PostgreSQL 16, and evaluate live operational alerts—including **still-waiting delay alerts** that fire *while* patients or prescriptions are still waiting and auto-resolve as soon as service progresses.

---

## Directory Layout

```text
spark/
├── common/
│   ├── __init__.py
│   ├── config.py        # Environment-driven configuration, validation & default alert thresholds
│   ├── schemas.py       # Explicit PySpark StructTypes & shared enum constants matching database/events.md
│   ├── spark_utils.py   # Low-RAM SparkSession builder, Kafka stream reader & shared dual-query lifecycle runner
│   └── db.py            # PostgreSQL ThreadedConnectionPool, retried transactions, alert helpers & BackgroundAlertSweeper
├── clinic_job/
│   ├── __init__.py
│   └── job.py           # Consumes clinic-events-clean -> Postgres (`spark-clinic`, Spark UI :4040)
├── pharmacy_job/
│   ├── __init__.py
│   └── job.py           # Consumes pharmacy-events-clean -> Postgres (`spark-pharmacy`, Spark UI :4041)
└── README.md
```

---

## Prerequisites & Runtime Notes

- All 4 Kafka Structured Streaming JARs (`spark-sql-kafka`, `spark-token-provider-kafka`, `kafka-clients`, `commons-pool2`) are pre-installed in `/opt/spark/jars/` inside `clinic-queue-spark:3.5.7`, and `psycopg2-binary==2.9.10` is pre-installed (all PostgreSQL writes use `psycopg2` via `ThreadedConnectionPool`; Spark JDBC is not used). **Do NOT pass `--packages` to `spark-submit`.**
- `PYTHONPATH=/opt/spark-app` and `PYTHONUNBUFFERED=1` are set in `infra/docker-compose.yml`, which mounts `../spark` to `/opt/spark-app`.
- Checkpoints persist in the shared Docker volume mounted at `/checkpoints` (`/checkpoints/clinic_job/{events,metrics}` and `/checkpoints/pharmacy_job/{events,metrics}`).
- Each job runs in its own dedicated Docker Compose service (`spark-clinic` and `spark-pharmacy`), each capped at `mem_limit: 1024m` with `restart: unless-stopped`, `--master local[2] --driver-memory 512m`, and `spark.sql.shuffle.partitions=3`.

---

## Running Both Streaming Jobs

Both jobs are managed directly as Docker Compose services (`spark-clinic` and `spark-pharmacy`) with standard container `stdout`/`stderr` logging:

### Start or Rebuild Both Services
```powershell
docker compose -f infra/docker-compose.yml up -d --build spark-clinic spark-pharmacy
```

### Inspect Live Logs
```powershell
docker logs -f --tail 50 spark-clinic
docker logs -f --tail 50 spark-pharmacy
```

### Stop or Restart Cleanly (`SIGTERM` triggers clean sweeper, query, and DB pool teardown)
```powershell
docker compose -f infra/docker-compose.yml stop spark-clinic spark-pharmacy
docker compose -f infra/docker-compose.yml restart spark-clinic spark-pharmacy
```

---

## Spark Web UI URLs

| Service | Kafka Topic | Checkpoint Path | Spark UI URL |
| :--- | :--- | :--- | :--- |
| **`spark-clinic`** | `clinic-events-clean` | `/checkpoints/clinic_job/{events,metrics}` | http://localhost:4040 |
| **`spark-pharmacy`** | `pharmacy-events-clean` | `/checkpoints/pharmacy_job/{events,metrics}` | http://localhost:4041 |

---

## Configuration & Alert Threshold Overrides

Configure environment variables under `spark-clinic` / `spark-pharmacy` in `infra/docker-compose.yml` (or pass via `docker compose run -e KEY=VALUE ...`). Invalid numeric values fail fast with a descriptive `ValueError`. Default thresholds are calibrated against `generator/models.py` so they stay quiet in `normal` mode and reliably trigger in `busy` mode.

| Environment Variable | Default | Description |
| :--- | :--- | :--- |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Internal Kafka bootstrap servers |
| `KAFKA_CLINIC_CLEAN_TOPIC` | `clinic-events-clean` | Cleaned clinic events topic |
| `KAFKA_PHARMACY_CLEAN_TOPIC` | `pharmacy-events-clean` | Cleaned pharmacy events topic |
| `KAFKA_STARTING_OFFSETS` | `earliest` | Kafka starting offsets (`earliest` or `latest`) |
| `KAFKA_MAX_OFFSETS_PER_TRIGGER` | `2000` | Backpressure cap per micro-batch |
| `PG_HOST` | `postgres` | PostgreSQL hostname |
| `PG_PORT` | `5432` | PostgreSQL port |
| `PG_DATABASE` | `clinic_queue` | PostgreSQL database name |
| `PG_USER` | `admin` | PostgreSQL user |
| `PG_PASSWORD` | `admin123` | PostgreSQL password |
| `SPARK_CHECKPOINT_DIR` | `/checkpoints` | Base directory for Structured Streaming checkpoints |
| `SPARK_TRIGGER_INTERVAL` | `3 seconds` | Micro-batch `processingTime` trigger interval |
| `SPARK_SHUFFLE_PARTITIONS` | `3` | Shuffle partition count matching 3 Kafka partitions |
| `SPARK_JOIN_BOUND_SECONDS` | `300` | Stream-stream inner join time bound (seconds) for pairing start/end lifecycle events |
| `CLINIC_SPARK_UI_PORT` | `4040` | Clinic Spark UI port |
| `PHARMACY_SPARK_UI_PORT` | `4041` | Pharmacy Spark UI port |
| `ALERT_SWEEP_INTERVAL_SECONDS` | `5.0` | Background daemon thread alert evaluation interval |
| `CLINIC_WAIT_ALERT_SECONDS` | `10.0` | Still-waiting clinic patient delay threshold (`CRITICAL` at `2x` or `CRITICAL` priority) |
| `CLINIC_DEPT_QUEUE_ALERT_THRESHOLD` | `5` | Active `WAITING` patients per department threshold (`CRITICAL` at `2x`) |
| `PHARMACY_WAIT_ALERT_SECONDS` | `10.0` | Still-waiting / dispensing prescription delay threshold (`CRITICAL` at `2x` or `CRITICAL` priority) |
| `PHARMACY_QUEUE_ALERT_THRESHOLD` | `8` | Total active pharmacy queue (`WAITING + DISPENSING`) threshold (`CRITICAL` at `2x`) |
| `PHARMACY_COUNTER_QUEUE_ALERT_THRESHOLD` | `4` | Per-counter active pharmacy queue (`WAITING + DISPENSING`) threshold (`CRITICAL` at `2x`) |

---

## Streaming Architecture & Still-Waiting Alert Design

### 1. Dual Structured Streaming Queries per Service
Each service (`spark-clinic` and `spark-pharmacy`) runs **two concurrent `StreamingQuery` pipelines** inside one `SparkSession` via `run_dual_streaming_job()`, backed by a shared `ThreadedConnectionPool` with bounded exponential-backoff retries on transient PostgreSQL errors (`OperationalError`, `InterfaceError`, deadlocks, lock timeouts):

- **Clinic Service (`clinic_job/job.py`):**
  - **Query 1 — `clinic_events_and_state` (`outputMode("update")`, trigger `3 seconds`):**
    1. **`clinic_events`**: Idempotent insert (`ON CONFLICT (event_id) DO NOTHING`).
    2. **`room_status`**: Upserts explicit `ROOM_STATUS` events and room transitions derived from `CONSULT_START`/`CONSULT_END`, guarded by `WHERE room_status.last_event_time <= EXCLUDED.last_event_time`.
    3. **`active_clinic_queue`**: Monotonic per-`visit_id` state machine (`WAITING` → `IN_CONSULT` → `COMPLETED`) using `COALESCE`, `LEAST`/`GREATEST`, and status rank guards.
    4. **`operational_alerts`**: Evaluates still-waiting patient delays and department waiting-queue thresholds.
  - **Query 2 — `clinic_1m_windowed_metrics` (`outputMode("append")`, trigger `3 seconds`):**
    - Computes 1-minute tumbling-window KPIs (`avg_wait_seconds`, `avg_consult_seconds`, `completed_consults`) natively in Spark using a watermarked 2-way stream-stream inner join bounded by `SPARK_JOIN_BOUND_SECONDS` (`default 300s`) + `groupBy(window("event_time", "1 minute"), department)`.
    - Computes accurate point-in-time `current_waiting_count` **as of each closed window's `window_end`** from `active_clinic_queue` (`check_in_time <= window_end` and not yet started/ended at `window_end`) so historical charts and Kafka replays remain exact.

- **Pharmacy Service (`pharmacy_job/job.py`):**
  - **Query 1 — `pharmacy_events_and_state` (`outputMode("update")`, trigger `3 seconds`):**
    1. **`pharmacy_events`**: Idempotent insert (`ON CONFLICT (event_id) DO NOTHING`).
    2. **`active_pharmacy_queue`**: Monotonic per-`prescription_id` state machine (`WAITING` → `DISPENSING` → `DISPENSED`) computing `wait_seconds` and `turnaround_seconds`.
    3. **`operational_alerts`**: Evaluates still-waiting/dispensing prescription delays and total/per-counter queue thresholds.
  - **Query 2 — `pharmacy_1m_windowed_metrics` (`outputMode("append")`, trigger `3 seconds`):**
    - Computes 1-minute tumbling-window KPIs (`avg_wait_seconds`, `avg_turnaround_seconds`, `dispensed_count`) natively in Spark per `counter_id` and `'ALL'` using a watermarked 2-way stream-stream inner join bounded by `SPARK_JOIN_BOUND_SECONDS` (`default 300s`).
    - Computes accurate point-in-time `current_queue_length` **as of each closed window's `window_end`** from `active_pharmacy_queue` (`rx_received_time <= window_end` and not yet dispensing/dispensed at `window_end`).

### 2. Why Still-Waiting Alerts Need a Background Sweeper Thread
In standard Kafka-driven streaming, `foreachBatch` only executes when new Kafka messages arrive. If a patient checks in (or a prescription enters the pharmacy queue) and **no subsequent events arrive** during a quiet period, a purely event-triggered job would never notice that `NOW() - check_in_time` has crossed the wait threshold until the patient is finally called (too late to act!).

To solve this cleanly:
- Both jobs run a lightweight **`BackgroundAlertSweeper`** daemon thread every **5 seconds** that calls the exact same idempotent PostgreSQL alert-evaluation function (`evaluate_clinic_alerts_in_tx` / `evaluate_pharmacy_alerts_in_tx`).
- A transaction-scoped PostgreSQL advisory lock (`pg_advisory_xact_lock`) serializes `foreachBatch` and background sweeps per domain so concurrent evaluations never race or deadlock.
- Alerts are deduplicated by deterministic `alert_key` (`CLINIC_WAIT:<visit_id>`, `CLINIC_DEPT_QUEUE:<dept>`, `PHARMACY_WAIT:<rx_id>`, `PHARMACY_QUEUE:<counter|ALL>`):
  - While breaching: `is_active = TRUE`, `actual_value` and `message` stay fresh, and original `triggered_at` is preserved.
  - Once cleared (e.g., patient moves to `IN_CONSULT`/`COMPLETED`, prescription becomes `DISPENSED`, or queue length drops below threshold): `is_active` flips to `FALSE` and `resolved_at = NOW()` is recorded automatically.
