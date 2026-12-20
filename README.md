# Project 17 — Real-time Outpatient Clinic & Pharmacy Queue

A real-time streaming analytics and operations monitoring platform for an outpatient clinic and pharmacy. A stateful Python simulator streams patient check-ins, consultation room transitions, and pharmacy dispensing events through Kafka, Apache NiFi ETL validation, and Apache Spark Structured Streaming into PostgreSQL 16, visualized live on an executive operations command-center dashboard.

---

## Architecture & Pipeline

```text
Generator (Python)
   │
   ▼
Kafka Raw Topics (clinic-events-raw, pharmacy-events-raw)
   │
   ▼
Apache NiFi 2.10.0 ETL (Validate, Normalize, Enrich ingested_at, Kafka DLQ Routing)
   │                                              └─► Kafka DLQ Topics (clinic-events-dlq, pharmacy-events-dlq)
   ▼
Kafka Clean Topics (clinic-events-clean, pharmacy-events-clean)
   │
   ▼
Apache Spark 3.5.7 Structured Streaming (Clinic Job :4040 + Pharmacy Job :4041 + 5s Alert Sweeper)
   │
   ▼
PostgreSQL 16 (clinic_queue — Events, Live State, 1-Min Windowed KPIs, Deduplicated Alerts)
   │
   ▼
Streamlit Executive Operations Dashboard (http://localhost:8501)
```

### Core Capabilities
- Ingests three operational domains: **kiosk check-ins**, **consultation room status & visits**, and **pharmacy dispensing counters**.
- Enforces schema quality in **Apache NiFi** (routing malformed/invalid events to Kafka Dead-Letter Queue topics `clinic-events-dlq` / `pharmacy-events-dlq` with diagnostic `validation.reason` headers while normalizing enums, UUIDs, UTC timestamps, and enriching `ingested_at`).
- Computes **natively in Spark Structured Streaming**: 1-minute tumbling-window KPIs (`avg_wait_seconds`, `avg_consult_seconds`, `completed_consults`, `avg_turnaround_seconds`, `dispensed_count`) using watermarked 2-way stream-stream inner joins + `groupBy(window("event_time", "1 minute"), ...)`.
- Uses a **hybrid streaming + sweeper design**: Spark Structured Streaming handles event-time windowed aggregations (`withWatermark` + `groupBy(window)`), while a 5-second PostgreSQL background sweeper evaluates **"still-waiting" SLA alerts** (`NOW() - check_in_time` / `NOW() - rx_received_time`) and auto-resolves them—because Kafka-driven Spark micro-batches do not trigger during quiet intervals when no new events arrive.
- Persists all events, live state, metrics, and alerts idempotently in **PostgreSQL 16** and renders them in a clinical light-mode **Hospital Operations Dashboard**.

---

## Events & Kafka Topics

| Source | Events | Raw Topic | Clean Topic | Dead-Letter Topic |
| :--- | :--- | :--- | :--- | :--- |
| Kiosk | `CHECK_IN` | `clinic-events-raw` | `clinic-events-clean` | `clinic-events-dlq` |
| Consultation Room | `CONSULT_START`, `CONSULT_END`, `ROOM_STATUS` | `clinic-events-raw` | `clinic-events-clean` | `clinic-events-dlq` |
| Pharmacy Counter | `RX_RECEIVED`, `DISPENSE_START`, `DISPENSED` | `pharmacy-events-raw` | `pharmacy-events-clean` | `pharmacy-events-dlq` |

Full event contracts and schema definitions live in [`database/events.md`](database/events.md) and [`database/init/01_schema.sql`](database/init/01_schema.sql).

---

## End-to-End Quickstart Runbook

Run all commands from the repository root.

### One-Command Pipeline Helper (`demo.ps1`)

For Windows PowerShell, `demo.ps1` automates startup, status inspection, and synchronized resets (clearing PostgreSQL, Kafka topics, NiFi queues, and Spark checkpoints together):

```powershell
.\demo.ps1 start    # Start Docker stack, deploy NiFi ETL, launch both Spark jobs
.\demo.ps1 status   # Show container health, Spark PIDs, Kafka topics & Postgres row counts
.\demo.ps1 reset    # Clean synchronized demo reset across Postgres + Kafka + NiFi + Spark
```

> **Port 5432 in use?** Set `$env:PG_HOST_PORT = "5433"` before starting Docker Compose (`infra/docker-compose.yml` uses `${PG_HOST_PORT:-5432}:5432`), and `dashboard/db.py` will automatically connect on `5433`.

### Manual Step-by-Step Setup

### 1. Start Docker Infrastructure (Kafka, PostgreSQL, NiFi, Spark)

```powershell
docker compose -f infra/docker-compose.yml up -d
docker compose -f infra/docker-compose.yml ps -a
```

Wait ~60–90 seconds for NiFi (`https://localhost:8443/nifi`) to finish initializing and verify `kafka-init` exited cleanly (`Exited (0)`).

### 2. Deploy & Start the Apache NiFi ETL Flow

```powershell
python nifi/deploy_flow.py
```

This idempotently creates, validates, enables, and starts the `Clinic-Pharmacy-ETL` Process Group and exports [`nifi/flow/clinic_pharmacy_etl.json`](nifi/flow/clinic_pharmacy_etl.json).

### 3. Start Both Spark Structured Streaming Jobs

All Kafka and PostgreSQL JARs are baked into `clinic-queue-spark:3.5.7` (do not pass `--packages`).

```powershell
# Build (if needed) and start both Spark jobs:
# Clinic Job (Spark UI: http://localhost:4040) & Pharmacy Job (Spark UI: http://localhost:4041)
docker compose -f infra/docker-compose.yml up -d --build spark-clinic spark-pharmacy
```

Verify both jobs are running cleanly:

```powershell
docker compose -f infra/docker-compose.yml logs --tail=20 spark-clinic spark-pharmacy
```

### 4. Launch the Executive Operations Dashboard

```powershell
python -m venv dashboard\.venv
.\dashboard\.venv\Scripts\pip.exe install -r dashboard\requirements.txt
.\dashboard\.venv\Scripts\streamlit.exe run dashboard\app.py --server.port 8501
```

### 5. Run the Event Simulator (`normal` & `busy` Demo Modes)

First-time generator venv setup:

```powershell
python -m venv generator\.venv
.\generator\.venv\Scripts\pip.exe install -r generator\requirements.txt
```

**Healthy Baseline (`normal` mode — low queues, zero alerts):**

```powershell
.\generator\.venv\Scripts\python.exe generator\simulator.py --bootstrap-servers localhost:29092 --mode normal --bad-event-rate 0.05
```

**Peak Surge Demo (`busy` mode — triggers live SLA alerts & auto-resolution as patients enter consultation / get dispensed):**

```powershell
.\generator\.venv\Scripts\python.exe generator\simulator.py --bootstrap-servers localhost:29092 --mode busy --bad-event-rate 0.10 --speed 2.0
```

While the simulator is running in `busy` mode, watch active SLA alerts trigger on the dashboard and automatically transition into **SLA Alerts & Escalations → Auto-Resolved Alerts Audit** as delayed visits move into consultation and prescriptions finish dispensing. Before a fresh run, execute `.\demo.ps1 reset` for a synchronized Postgres + Kafka + NiFi + Spark reset (the in-dashboard DB reset via `ENABLE_DASHBOARD_DB_RESET` is disabled by default).

---

## Web UIs & Local Credentials

| Service | URL / Address | Credentials / Notes |
| :--- | :--- | :--- |
| **Operations Dashboard** | http://localhost:8501 | No login required (auto-refreshes every 5s by default) |
| **Apache NiFi UI** | https://localhost:8443/nifi | User: `admin` / Pass: `adminadmin123` (accept self-signed cert) |
| **Spark Clinic Job UI** | http://localhost:4040 | Active while `clinic_job/job.py` is running |
| **Spark Pharmacy Job UI** | http://localhost:4041 | Active while `pharmacy_job/job.py` is running |
| **PostgreSQL 16** | `localhost:5432` (`PG_HOST_PORT=5433` optional, DB `clinic_queue`) | User: `admin` / Pass: `admin123` |
| **Kafka Broker (Host)** | `localhost:29092` | Internal container listener: `kafka:9092` |

---

## Repository Structure

| Folder | Content | Owner |
| :--- | :--- | :--- |
| `infra/` | Docker Compose stack & custom Spark image | Fetyan |
| `database/` | Event contracts (`events.md`) & PostgreSQL schema (`init/01_schema.sql`) | Youssef Zahran |
| `generator/` | Stateful clinic & pharmacy simulator + fault injector | Zain |
| `nifi/` | Programmatic NiFi 2.10.0 ETL deployer & exported flow JSON | Maya |
| `spark/common/` | Shared Spark config, schemas, Kafka reader, DB helpers & alert sweeper | Mohamed Tamer |
| `spark/clinic_job/` | Clinic Structured Streaming analytics, room state & SLA alerting | Mohamed Tamer |
| `spark/pharmacy_job/` | Pharmacy Structured Streaming analytics, turnaround & SLA alerting | Moaz |
| `dashboard/` | Executive real-time Streamlit & Plotly operations dashboard | Waleed |
| `report/` | Project report sections and presentation assets | Everyone, assembled by Waleed |

Milestone tracking is maintained in [TODO.md](TODO.md).
