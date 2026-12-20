# Apache NiFi 2.10.0 Real-Time ETL Flow (Phase 3)

This directory contains the programmatic deployer, standalone domain Groovy ETL scripts, and exported Flow Definition JSON for **Project 17: Real-time Outpatient Clinic & Pharmacy Queue**'s Apache NiFi 2.10.0 ETL layer.

NiFi acts as the real-time **schema gatekeeper, normalizer, and enricher** between the raw Kafka ingestion topics (`*-raw`) and the clean Kafka topics (`*-clean`) consumed downstream by Apache Spark Structured Streaming.

```text
nifi/
├── deploy_flow.py                    # Idempotent NiFi 2.10.0 REST API flow deployer (stdlib only)
├── scripts/
│   ├── validate_clinic.groovy        # Clinic-only validator, normalizer, length guard & enricher
│   └── validate_pharmacy.groovy      # Pharmacy-only validator, normalizer, length guard & enricher
├── flow/
│   └── clinic_pharmacy_etl.json      # Exported NiFi Flow Definition JSON (updated on deploy)
└── README.md
```

---

## 1. Architecture Overview

Inside the root canvas, `deploy_flow.py` creates a dedicated Process Group named **`Clinic-Pharmacy-ETL`** containing **1 shared Controller Service**, **10 processors** (5 per branch), and **12 connections** (6 per branch):

```text
                       ┌─────────────────────────────────────────────────────────────┐
                       │         Process Group: Clinic-Pharmacy-ETL                  │
                       │  Shared Controller Service: Kafka3-Clinic-Pharmacy-Broker   │
                       │                   (bootstrap.servers = kafka:9092)          │
                       └─────────────────────────────────────────────────────────────┘

CLINIC ETL BRANCH
  [Consume Clinic Raw] ──► [Validate, Normalize & Enrich Clinic] ──► [Publish Clinic Clean]
   (ConsumeKafka)           (ExecuteGroovyScript)                     (PublishKafka)
   clinic-events-raw               │ failure                                 │ failure
   group: nifi-clinic-etl          ▼                                         │
                          [Publish Clinic DLQ] ──► [Clinic Dead-Letter] ◄────┘
                           (PublishKafka)           (LogAttribute, WARN, metadata-only)
                           clinic-events-dlq

PHARMACY ETL BRANCH
  [Consume Pharmacy Raw] ─► [Validate, Normalize & Enrich Pharmacy] ─► [Publish Pharmacy Clean]
   (ConsumeKafka)            (ExecuteGroovyScript)                      (PublishKafka)
   pharmacy-events-raw              │ failure                                  │ failure
   group: nifi-pharmacy-etl         ▼                                          │
                           [Publish Pharmacy DLQ] ─► [Pharmacy Dead-Letter] ◄──┘
                            (PublishKafka)            (LogAttribute, WARN, metadata-only)
                            pharmacy-events-dlq
```

---

## 2. Components & Processor Roles

All components use native **Apache NiFi 2.10.0** classes (no legacy NiFi 1.x `*_2_6` Kafka processors, no XML templates, and no redundant `JoltTransformJSON` re-serialization hop).

| Component | NiFi 2.10.0 Class | Role in Pipeline |
| :--- | :--- | :--- |
| **Kafka3-Clinic-Pharmacy-Broker** | `org.apache.nifi.kafka.service.Kafka3ConnectionService` | Shared Controller Service connecting both branches to the internal Kafka broker (`kafka:9092`, `PLAINTEXT`, `read_committed`). |
| **Consume Clinic Raw** / **Consume Pharmacy Raw** | `org.apache.nifi.kafka.processors.ConsumeKafka` | Consumes from `clinic-events-raw` (`group=nifi-clinic-etl`) and `pharmacy-events-raw` (`group=nifi-pharmacy-etl`) with `auto.offset.reset=earliest` and `Processing Strategy=FLOW_FILE`. |
| **Validate, Normalize & Enrich Clinic** / **Pharmacy** | `org.apache.nifi.processors.groovyx.ExecuteGroovyScript` | Loads [`nifi/scripts/validate_clinic.groovy`](scripts/validate_clinic.groovy) / [`nifi/scripts/validate_pharmacy.groovy`](scripts/validate_pharmacy.groovy). Enforces all contract rules in [`database/events.md`](../database/events.md) Section 5 and PostgreSQL `VARCHAR(N)` column bounds from [`database/init/01_schema.sql`](../database/init/01_schema.sql), stamps canonical UTC ms `ingested_at` directly in-pass, and overwrites `kafka.key` with the canonical entity key. Routes invalid records to `failure` with `validation.reason` and zero NiFi error bulletins. |
| **Publish Clinic Clean** / **Publish Pharmacy Clean** | `org.apache.nifi.kafka.processors.PublishKafka` | Publishes clean, single-line UTF-8 JSON events to `clinic-events-clean` and `pharmacy-events-clean` with `acks=all` and `Kafka Key=${kafka.key}` (strictly enforced by Groovy) so downstream Spark Structured Streaming preserves per-visit, per-room, and per-prescription partition ordering. |
| **Publish Clinic DLQ** / **Publish Pharmacy DLQ** | `org.apache.nifi.kafka.processors.PublishKafka` | Persists rejected/invalid raw events to Kafka Dead-Letter Queue topics (`clinic-events-dlq`, `pharmacy-events-dlq`) with `validation.reason`, `validation.status`, `event.domain`, `event_id`, and source Kafka coordinates attached as Kafka message headers. |
| **Clinic Dead-Letter** / **Pharmacy Dead-Letter** | `org.apache.nifi.processors.standard.LogAttribute` | Metadata-only audit log sink downstream of `Publish * DLQ` (and fallback for publish failures). Logs `validation.reason`, `event_id`, Kafka coordinates, and key at `WARN` level (`Log Payload = false` to avoid unbounded log growth, since full payloads are persisted in `*-dlq`), then cleanly auto-terminates `success`. |

---

## 3. Enforced Data Contract Rules

All rules match [`database/events.md`](../database/events.md) Section 5, [`database/init/01_schema.sql`](../database/init/01_schema.sql), and [`generator/fault_injector.py`](../generator/fault_injector.py):

### Rejected to Dead-Letter (`failure`)
- Malformed, truncated, empty, or non-object JSON payloads.
- Missing, non-string, or invalid UUID `event_id`.
- Missing or invalid ISO-8601 `event_time` (must include `Z` or explicit timezone offset and represent a valid calendar date/time).
- Unknown or cross-domain `event_type` (e.g., `RX_RECEIVED` arriving on `clinic-events-raw`, `CHECK_IN` arriving on `pharmacy-events-raw`, `UNKNOWN_EVENT`, `PHARMACY_CANCELLED`).
- Missing or blank required identifiers per event type:
  - `CHECK_IN`: `patient_id`, `visit_id`, `department`
  - `CONSULT_START`, `CONSULT_END`: `patient_id`, `visit_id`, `department`, `room_id`, `doctor_id`
  - `ROOM_STATUS`: `room_id`, `department`, `status`
  - `RX_RECEIVED`, `DISPENSE_START`, `DISPENSED`: `prescription_id`, `patient_id`, `visit_id`, `counter_id`
- Invalid enum values (e.g., `ROOM_STATUS.status = "ON_BREAK"`, invalid `priority`, invalid `outcome`).
- Non-positive or non-integer `item_count` (`<= 0`) on `RX_RECEIVED` (or whenever provided on any pharmacy event).
- Oversized strings exceeding PostgreSQL `VARCHAR(N)` column bounds in `01_schema.sql` (`priority` > 16; `event_type`/`status`/`outcome` > 32; `patient_id`/`visit_id`/`department`/`room_id`/`doctor_id`/`kiosk_id`/`prescription_id`/`counter_id`/`pharmacist_id` > 64), rejected with `field_too_long:<field>:max_<N>` before they can trigger Spark/PostgreSQL `StringDataRightTruncation`.

### Normalized & Enriched (`success` → `*-clean`)
- **Trim whitespace:** strips leading/trailing spaces from all string fields.
- **Lowercase UUID:** normalizes `event_id` to lowercase hex.
- **Uppercase enums:** normalizes `event_type`, `priority`, `status`, and `outcome` to `UPPERCASE`.
- **Canonical UTC timestamp:** converts any valid ISO-8601 offset timestamp (e.g., `+02:00`, `+00:00`, microsecond precision) to `YYYY-MM-DDTHH:MM:SS.SSSZ`.
- **Optional defaults:** populates omitted/null defaults (`priority="NORMAL"` on `CHECK_IN`/`RX_RECEIVED`, `outcome="COMPLETED"` and `prescription_issued=false` on `CONSULT_END`).
- **Enrichment:** stamps/overwrites `ingested_at` with canonical UTC millisecond timestamp directly inside `ExecuteGroovyScript` (single JSON parse/serialize pass).
- **Strict Canonical Kafka Key:** always sets `kafka.key` to the canonical entity key (`visit_id` for clinic visits, `room_id` for `ROOM_STATUS`, `prescription_id` for pharmacy events), never trusting an arbitrary incoming raw message key.

---

## 4. Viewing the Flow in the NiFi UI

1. Ensure the Docker stack is running (`docker compose -f infra/docker-compose.yml up -d`).
2. Open **https://localhost:8443/nifi** in your browser (accept the self-signed HTTPS certificate).
3. Sign in with:
   - **Username:** `admin`
   - **Password:** `adminadmin123`
4. Double-click the **`Clinic-Pharmacy-ETL`** Process Group on the root canvas to inspect both live pipelines, throughput counters, and dead-letter quarantine counts.

---

## 5. Re-Deploying & Exporting the Flow

`nifi/deploy_flow.py` is **idempotent** and requires only the Python 3 standard library:

```bash
python nifi/deploy_flow.py
```

Running it will:
1. Authenticate against `https://localhost:8443/nifi-api/access/token` and verify required NiFi 2.10.0 processor/controller-service classes.
2. Cleanly stop, empty, disable, and delete any existing `Clinic-Pharmacy-ETL` Process Group.
3. Recreate the Process Group, `Kafka3ConnectionService`, all 10 processors (loading `nifi/scripts/validate_*.groovy`), labels, and 12 connections.
4. Enable the Controller Service, verify every processor is `VALID`, and start the entire flow.
5. Export the live Process Group Flow Definition JSON to [`nifi/flow/clinic_pharmacy_etl.json`](flow/clinic_pharmacy_etl.json) (mounted inside the NiFi container at `/opt/nifi/nifi-current/flows/clinic_pharmacy_etl.json`).

Optional flags:

```bash
python nifi/deploy_flow.py --nifi-url https://localhost:8443 --kafka-brokers kafka:9092 --no-start
```
