# Event Data Contract — Real-time Outpatient Clinic & Pharmacy Queue

This document defines the strict event contract for **Project 17**. Every producer (Python generator), ETL processor (Apache NiFi), stream processor (Apache Spark Structured Streaming), and database writer (PostgreSQL 16) **must** conform to these schemas, partition keys, and validation rules.

---

## 1. Kafka Topics & Partitioning Strategy

All topics are provisioned automatically by `kafka-init` with **3 partitions** and **replication factor 1**.

| Stage | Topic Name | Domain | Event Types | Kafka Partition Key (UTF-8) |
| :--- | :--- | :--- | :--- | :--- |
| Raw | `clinic-events-raw` | Clinic | `CHECK_IN`, `CONSULT_START`, `CONSULT_END`, `ROOM_STATUS` | `visit_id` (or `room_id` for `ROOM_STATUS`) |
| Clean | `clinic-events-clean` | Clinic | `CHECK_IN`, `CONSULT_START`, `CONSULT_END`, `ROOM_STATUS` | `visit_id` (or `room_id` for `ROOM_STATUS`) |
| Raw | `pharmacy-events-raw` | Pharmacy | `RX_RECEIVED`, `DISPENSE_START`, `DISPENSED` | `prescription_id` |
| Clean | `pharmacy-events-clean` | Pharmacy | `RX_RECEIVED`, `DISPENSE_START`, `DISPENSED` | `prescription_id` |

### Why These Partition Keys?
- **`visit_id`** (`CHECK_IN`, `CONSULT_START`, `CONSULT_END`): Guarantees per-visit ordering on a single Kafka partition so Spark receives a patient's clinic lifecycle sequentially.
- **`room_id`** (`ROOM_STATUS`): Guarantees per-room ordering so live room status transitions (`AVAILABLE` → `OCCUPIED` → `CLEANING` → `AVAILABLE`) are processed in order.
- **`prescription_id`** (`RX_RECEIVED`, `DISPENSE_START`, `DISPENSED`): Guarantees per-prescription ordering across pharmacy lifecycle stages.

> **Important:** Apache NiFi must preserve (or re-extract) the exact same partition key when writing from `*-raw` to `*-clean`.

---

## 2. Common Envelope & Naming Conventions

Every event is a single-line UTF-8 JSON object containing the following common envelope fields:

| Field | Type | Required (Raw) | Required (Clean) | Format / Rules |
| :--- | :--- | :---: | :---: | :--- |
| `event_id` | `string` (UUID) | Yes | Yes | Globally unique UUID v4 (e.g., `550e8400-e29b-41d4-a716-446655440000`). Primary idempotency key in PostgreSQL. |
| `event_type` | `string` (enum) | Yes | Yes | One of the 7 event types below. Normalized to `UPPERCASE` by NiFi. |
| `event_time` | `string` (ISO-8601) | Yes | Yes | Event occurrence timestamp in UTC (`YYYY-MM-DDTHH:MM:SS.sssZ`). |
| `ingested_at` | `string` (ISO-8601) | No (ignored if sent) | **Yes** | UTC timestamp **added by NiFi** when routing to `*-clean`. |

### Standard Identifier & Enum Conventions
- **`patient_id`**: `PAT-XXXXX` (e.g., `PAT-10042`)
- **`visit_id`**: `VIS-YYYYMMDD-XXXX` (e.g., `VIS-20260501-0001`)
- **`prescription_id`**: `RX-YYYYMMDD-XXXX` (e.g., `RX-20260501-0001`)
- **`room_id`**: `ROOM-XXX` (e.g., `ROOM-101`)
- **`doctor_id`**: `DOC-XX` (e.g., `DOC-07`)
- **`kiosk_id`**: `KIOSK-XX` (e.g., `KIOSK-01`)
- **`counter_id`**: `PHARM-CX` (e.g., `PHARM-C1`, `PHARM-C2`, `PHARM-C3`)
- **`pharmacist_id`**: `PH-XX` (e.g., `PH-03`)
- **`department`**: Non-empty trimmed string (standard values: `General Medicine`, `Cardiology`, `Pediatrics`, `Orthopedics`, `Dermatology`)
- **`priority`**: `NORMAL` | `URGENT` | `CRITICAL` (defaults to `NORMAL` when omitted)
- **`status`** (`ROOM_STATUS` only): `AVAILABLE` | `OCCUPIED` | `CLEANING` | `OUT_OF_SERVICE`
- **`outcome`** (`CONSULT_END` only): `COMPLETED` | `REFERRED` | `FOLLOW_UP`

---

## 3. Clinic Event Schemas (`clinic-events-*`)

### 3.1 `CHECK_IN`
Emitted by a clinic kiosk when a patient arrives and enters the waiting queue.
- **Kafka Key:** `visit_id`

| Field | Type | Required | Description |
| :--- | :--- | :---: | :--- |
| `event_id` | `string` (UUID) | Yes | Unique event identifier |
| `event_type` | `string` | Yes | `"CHECK_IN"` |
| `event_time` | `string` (ISO-8601 UTC) | Yes | Patient check-in timestamp |
| `patient_id` | `string` | Yes | Unique patient identifier |
| `visit_id` | `string` | Yes | Unique visit identifier |
| `department` | `string` | Yes | Target outpatient department |
| `priority` | `string` (enum) | No | `NORMAL` (default), `URGENT`, or `CRITICAL` |
| `kiosk_id` | `string` | No | Check-in kiosk identifier |
| `ingested_at` | `string` (ISO-8601 UTC) | Clean only | Added by NiFi |

**Sample JSON (Raw):**
```json
{
  "event_id": "1a2b3c4d-1111-4000-8000-000000000001",
  "event_type": "CHECK_IN",
  "event_time": "2026-05-01T09:00:12.450Z",
  "patient_id": "PAT-10042",
  "visit_id": "VIS-20260501-0001",
  "department": "Cardiology",
  "priority": "NORMAL",
  "kiosk_id": "KIOSK-01"
}
```

**Sample JSON (Clean — after NiFi):**
```json
{
  "event_id": "1a2b3c4d-1111-4000-8000-000000000001",
  "event_type": "CHECK_IN",
  "event_time": "2026-05-01T09:00:12.450Z",
  "patient_id": "PAT-10042",
  "visit_id": "VIS-20260501-0001",
  "department": "Cardiology",
  "priority": "NORMAL",
  "kiosk_id": "KIOSK-01",
  "ingested_at": "2026-05-01T09:00:12.612Z"
}
```

---

### 3.2 `CONSULT_START`
Emitted when a doctor calls a waiting patient into a consultation room. Marks the end of waiting time (`wait_seconds = CONSULT_START.event_time - CHECK_IN.event_time`).
- **Kafka Key:** `visit_id`

| Field | Type | Required | Description |
| :--- | :--- | :---: | :--- |
| `event_id` | `string` (UUID) | Yes | Unique event identifier |
| `event_type` | `string` | Yes | `"CONSULT_START"` |
| `event_time` | `string` (ISO-8601 UTC) | Yes | Consultation start timestamp |
| `patient_id` | `string` | Yes | Unique patient identifier |
| `visit_id` | `string` | Yes | Visit identifier matching `CHECK_IN` |
| `department` | `string` | Yes | Outpatient department |
| `room_id` | `string` | Yes | Consultation room identifier |
| `doctor_id` | `string` | Yes | Attending physician identifier |
| `ingested_at` | `string` (ISO-8601 UTC) | Clean only | Added by NiFi |

**Sample JSON (Raw):**
```json
{
  "event_id": "1a2b3c4d-1111-4000-8000-000000000002",
  "event_type": "CONSULT_START",
  "event_time": "2026-05-01T09:14:30.000Z",
  "patient_id": "PAT-10042",
  "visit_id": "VIS-20260501-0001",
  "department": "Cardiology",
  "room_id": "ROOM-101",
  "doctor_id": "DOC-07"
}
```

---

### 3.3 `CONSULT_END`
Emitted when a consultation concludes. Marks consultation duration (`consult_seconds = CONSULT_END.event_time - CONSULT_START.event_time`).
- **Kafka Key:** `visit_id`

| Field | Type | Required | Description |
| :--- | :--- | :---: | :--- |
| `event_id` | `string` (UUID) | Yes | Unique event identifier |
| `event_type` | `string` | Yes | `"CONSULT_END"` |
| `event_time` | `string` (ISO-8601 UTC) | Yes | Consultation end timestamp |
| `patient_id` | `string` | Yes | Unique patient identifier |
| `visit_id` | `string` | Yes | Visit identifier matching `CONSULT_START` |
| `department` | `string` | Yes | Outpatient department |
| `room_id` | `string` | Yes | Consultation room identifier |
| `doctor_id` | `string` | Yes | Attending physician identifier |
| `prescription_issued` | `boolean` | No | `true` if a pharmacy prescription was issued (default `false`) |
| `outcome` | `string` (enum) | No | `COMPLETED` (default), `REFERRED`, or `FOLLOW_UP` |
| `ingested_at` | `string` (ISO-8601 UTC) | Clean only | Added by NiFi |

**Sample JSON (Raw):**
```json
{
  "event_id": "1a2b3c4d-1111-4000-8000-000000000003",
  "event_type": "CONSULT_END",
  "event_time": "2026-05-01T09:28:45.000Z",
  "patient_id": "PAT-10042",
  "visit_id": "VIS-20260501-0001",
  "department": "Cardiology",
  "room_id": "ROOM-101",
  "doctor_id": "DOC-07",
  "prescription_issued": true,
  "outcome": "COMPLETED"
}
```

---

### 3.4 `ROOM_STATUS`
Emitted whenever a consultation room changes operational state (or as a periodic heartbeat).
- **Kafka Key:** `room_id`

| Field | Type | Required | Description |
| :--- | :--- | :---: | :--- |
| `event_id` | `string` (UUID) | Yes | Unique event identifier |
| `event_type` | `string` | Yes | `"ROOM_STATUS"` |
| `event_time` | `string` (ISO-8601 UTC) | Yes | Status change timestamp |
| `room_id` | `string` | Yes | Consultation room identifier |
| `department` | `string` | Yes | Department owning the room |
| `status` | `string` (enum) | Yes | `AVAILABLE`, `OCCUPIED`, `CLEANING`, or `OUT_OF_SERVICE` |
| `doctor_id` | `string` or `null` | No | Assigned doctor (`null` when unassigned/cleaning/out of service) |
| `visit_id` | `string` or `null` | No | Active visit ID when `status == "OCCUPIED"`, else `null` |
| `ingested_at` | `string` (ISO-8601 UTC) | Clean only | Added by NiFi |

**Sample JSON (Raw):**
```json
{
  "event_id": "1a2b3c4d-1111-4000-8000-000000000004",
  "event_type": "ROOM_STATUS",
  "event_time": "2026-05-01T09:14:31.000Z",
  "room_id": "ROOM-101",
  "department": "Cardiology",
  "status": "OCCUPIED",
  "doctor_id": "DOC-07",
  "visit_id": "VIS-20260501-0001"
}
```

---

## 4. Pharmacy Event Schemas (`pharmacy-events-*`)

### 4.1 `RX_RECEIVED`
Emitted when a prescription order arrives at a pharmacy counter queue.
- **Kafka Key:** `prescription_id`

| Field | Type | Required | Description |
| :--- | :--- | :---: | :--- |
| `event_id` | `string` (UUID) | Yes | Unique event identifier |
| `event_type` | `string` | Yes | `"RX_RECEIVED"` |
| `event_time` | `string` (ISO-8601 UTC) | Yes | Timestamp prescription entered pharmacy queue |
| `prescription_id` | `string` | Yes | Unique prescription identifier |
| `patient_id` | `string` | Yes | Unique patient identifier |
| `visit_id` | `string` | Yes | Originating clinic visit identifier |
| `department` | `string` | No | Originating clinic department |
| `counter_id` | `string` | Yes | Assigned pharmacy counter identifier |
| `item_count` | `integer` | Yes | Number of medication items (`>= 1`) |
| `priority` | `string` (enum) | No | `NORMAL` (default), `URGENT`, or `CRITICAL` |
| `ingested_at` | `string` (ISO-8601 UTC) | Clean only | Added by NiFi |

**Sample JSON (Raw):**
```json
{
  "event_id": "2b3c4d5e-2222-4000-8000-000000000005",
  "event_type": "RX_RECEIVED",
  "event_time": "2026-05-01T09:30:05.200Z",
  "prescription_id": "RX-20260501-0001",
  "patient_id": "PAT-10042",
  "visit_id": "VIS-20260501-0001",
  "department": "Cardiology",
  "counter_id": "PHARM-C1",
  "item_count": 3,
  "priority": "NORMAL"
}
```

---

### 4.2 `DISPENSE_START`
Emitted when a pharmacist picks up the prescription and begins preparing/dispensing it. Marks pharmacy queue wait time (`wait_seconds = DISPENSE_START.event_time - RX_RECEIVED.event_time`).
- **Kafka Key:** `prescription_id`

| Field | Type | Required | Description |
| :--- | :--- | :---: | :--- |
| `event_id` | `string` (UUID) | Yes | Unique event identifier |
| `event_type` | `string` | Yes | `"DISPENSE_START"` |
| `event_time` | `string` (ISO-8601 UTC) | Yes | Timestamp pharmacist began dispensing |
| `prescription_id` | `string` | Yes | Prescription identifier matching `RX_RECEIVED` |
| `patient_id` | `string` | Yes | Unique patient identifier |
| `visit_id` | `string` | Yes | Originating clinic visit identifier |
| `counter_id` | `string` | Yes | Pharmacy counter identifier |
| `pharmacist_id` | `string` | No | Pharmacist handling the prescription |
| `department` | `string` | No | Originating clinic department |
| `ingested_at` | `string` (ISO-8601 UTC) | Clean only | Added by NiFi |

**Sample JSON (Raw):**
```json
{
  "event_id": "2b3c4d5e-2222-4000-8000-000000000006",
  "event_type": "DISPENSE_START",
  "event_time": "2026-05-01T09:36:20.000Z",
  "prescription_id": "RX-20260501-0001",
  "patient_id": "PAT-10042",
  "visit_id": "VIS-20260501-0001",
  "counter_id": "PHARM-C1",
  "pharmacist_id": "PH-03",
  "department": "Cardiology"
}
```

---

### 4.3 `DISPENSED`
Emitted when the medication is handed over to the patient. Marks total prescription turnaround time (`turnaround_seconds = DISPENSED.event_time - RX_RECEIVED.event_time`).
- **Kafka Key:** `prescription_id`

| Field | Type | Required | Description |
| :--- | :--- | :---: | :--- |
| `event_id` | `string` (UUID) | Yes | Unique event identifier |
| `event_type` | `string` | Yes | `"DISPENSED"` |
| `event_time` | `string` (ISO-8601 UTC) | Yes | Timestamp medication was dispensed |
| `prescription_id` | `string` | Yes | Prescription identifier matching `RX_RECEIVED` |
| `patient_id` | `string` | Yes | Unique patient identifier |
| `visit_id` | `string` | Yes | Originating clinic visit identifier |
| `counter_id` | `string` | Yes | Pharmacy counter identifier |
| `pharmacist_id` | `string` | No | Pharmacist completing the dispense |
| `department` | `string` | No | Originating clinic department |
| `item_count` | `integer` | No | Number of medication items dispensed (`>= 1`) |
| `ingested_at` | `string` (ISO-8601 UTC) | Clean only | Added by NiFi |

**Sample JSON (Raw):**
```json
{
  "event_id": "2b3c4d5e-2222-4000-8000-000000000007",
  "event_type": "DISPENSED",
  "event_time": "2026-05-01T09:41:10.500Z",
  "prescription_id": "RX-20260501-0001",
  "patient_id": "PAT-10042",
  "visit_id": "VIS-20260501-0001",
  "counter_id": "PHARM-C1",
  "pharmacist_id": "PH-03",
  "department": "Cardiology",
  "item_count": 3
}
```

---

## 5. Apache NiFi ETL Contract (`*-raw` → `*-clean`)

Apache NiFi sits between the raw and clean Kafka topics and acts as the **schema gatekeeper, normalizer, and enricher** so downstream Spark jobs receive guaranteed clean records.

### 5.1 Validation & Rejection Rules
Any message failing **any** rule below **must be rejected** (routed to a failure/invalid-events log or quarantine relationship and **never** published to `*-clean`):

1. **JSON Integrity:** Message payload must parse as a valid JSON object (`{...}`). Truncated, empty, or non-JSON strings are rejected.
2. **Event ID:** `event_id` must be present, non-null, non-empty, and match the canonical UUID regex `^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`.
3. **Domain Event Type:** `event_type` (case-insensitive before normalization) must belong to the topic's domain:
   - `clinic-events-raw` → `{CHECK_IN, CONSULT_START, CONSULT_END, ROOM_STATUS}`
   - `pharmacy-events-raw` → `{RX_RECEIVED, DISPENSE_START, DISPENSED}`
4. **Timestamp Validity:** `event_time` must be present, non-null, and parse as a valid ISO-8601 timestamp with timezone (`Z` or explicit offset like `+00:00`). Reject `"not-a-date"`, empty strings, or nulls.
5. **Required Domain Identifiers (non-null and non-blank after trim):**
   - `CHECK_IN`: `patient_id`, `visit_id`, `department`
   - `CONSULT_START`, `CONSULT_END`: `patient_id`, `visit_id`, `department`, `room_id`, `doctor_id`
   - `ROOM_STATUS`: `room_id`, `department`, `status` (must be one of `AVAILABLE`, `OCCUPIED`, `CLEANING`, `OUT_OF_SERVICE`)
   - `RX_RECEIVED`: `prescription_id`, `patient_id`, `visit_id`, `counter_id`, and `item_count` must be an integer `>= 1`
   - `DISPENSE_START`, `DISPENSED`: `prescription_id`, `patient_id`, `visit_id`, `counter_id`

### 5.2 Normalization Rules
Applied to all valid messages prior to publishing to `*-clean`:

| Transformation | Target Fields | Rule |
| :--- | :--- | :--- |
| **Trim whitespace** | All string fields (`event_id`, `patient_id`, `visit_id`, `prescription_id`, `room_id`, `doctor_id`, `counter_id`, `pharmacist_id`, `kiosk_id`, `department`) | Strip leading and trailing spaces |
| **Uppercase enums** | `event_type`, `status`, `priority`, `outcome` | Convert to `UPPERCASE` (e.g., `"check_in"` → `"CHECK_IN"`, `"urgent"` → `"URGENT"`) |
| **Lowercase UUID** | `event_id` | Normalize UUID hex characters to lowercase |
| **Canonical UTC timestamp** | `event_time` | Normalize to ISO-8601 UTC (`YYYY-MM-DDTHH:MM:SS.SSS'Z'`) |
| **Default optional enums** | `priority` (on `CHECK_IN`, `RX_RECEIVED`), `outcome` (on `CONSULT_END`), `prescription_issued` (on `CONSULT_END`) | Default `priority` → `"NORMAL"`, `outcome` → `"COMPLETED"`, `prescription_issued` → `false` when null/missing |

### 5.3 Enrichment & Kafka Key Preservation
- **`ingested_at`**: NiFi injects `"ingested_at": "<current UTC ISO-8601 timestamp>"` into every clean JSON record (overwriting any spoofed value from raw).
- **Kafka Publish Key**:
  - Clinic clean topic: `visit_id` for `CHECK_IN` / `CONSULT_START` / `CONSULT_END`; `room_id` for `ROOM_STATUS`.
  - Pharmacy clean topic: `prescription_id` for `RX_RECEIVED` / `DISPENSE_START` / `DISPENSED`.

### 5.4 Examples of Invalid ("Bad") Raw Events NiFi Must Reject
These examples represent deliberate fault-injection cases for Phase 2 (Generator) and Phase 3 (NiFi testing):

```json
// 1. Broken / truncated JSON
{"event_id": "bad-json", "event_type": "CHECK_IN"
```
```json
// 2. Missing required visit_id / null patient_id
{"event_id": "99999999-9999-4000-8000-000000000001", "event_type": "CHECK_IN", "event_time": "2026-05-01T09:05:00Z", "patient_id": null, "department": "Cardiology"}
```
```json
// 3. Invalid timestamp
{"event_id": "99999999-9999-4000-8000-000000000002", "event_type": "RX_RECEIVED", "event_time": "05/01/2026 99:99", "prescription_id": "RX-1", "patient_id": "PAT-1", "visit_id": "VIS-1", "counter_id": "PHARM-C1", "item_count": 2}
```
```json
// 4. Unknown event_type or cross-domain event on wrong topic
{"event_id": "99999999-9999-4000-8000-000000000003", "event_type": "UNKNOWN_EVENT", "event_time": "2026-05-01T09:05:00Z", "patient_id": "PAT-1", "visit_id": "VIS-1"}
```
```json
// 5. Invalid item_count (<= 0) on RX_RECEIVED
{"event_id": "99999999-9999-4000-8000-000000000004", "event_type": "RX_RECEIVED", "event_time": "2026-05-01T09:05:00Z", "prescription_id": "RX-2", "patient_id": "PAT-1", "visit_id": "VIS-1", "counter_id": "PHARM-C1", "item_count": 0}
```
