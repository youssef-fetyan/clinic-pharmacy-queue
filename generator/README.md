# Generator — Real-Time Clinic & Pharmacy Event Simulator

Stateful Python simulator for **Project 17 (Real-time Outpatient Clinic & Pharmacy Queue)**. It models concurrent outpatient journeys across 5 departments, 10 consultation rooms, and 3 pharmacy counters, publishing strictly contract-compliant events (plus configurable NiFi fault-injection events) to Kafka.

All event schemas, enum values, UTC timestamps, topics, and partition keys follow [`database/events.md`](../database/events.md):

- **`clinic-events-raw`**: `CHECK_IN`, `CONSULT_START`, `CONSULT_END` (key: `visit_id`) and `ROOM_STATUS` (key: `room_id`)
- **`pharmacy-events-raw`**: `RX_RECEIVED`, `DISPENSE_START`, `DISPENSED` (key: `prescription_id`)

---

## Setup

### Windows (PowerShell)

```powershell
cd generator
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### Linux / macOS

```bash
cd generator
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

---

## Usage Examples

### 1. Dry-Run Verification (no Kafka required)

Prints `[category] (topic, key) <json-payload>` lines to stdout for 10 seconds in `busy` mode with 15% fault injection:

```powershell
python simulator.py --dry-run --duration 10 --mode busy --bad-event-rate 0.15
```

### 2. Normal Mode (Live Kafka)

Healthy queue lengths and wait times, running until `Ctrl+C`:

```powershell
python simulator.py --bootstrap-servers localhost:29092 --mode normal
```

### 3. Busy Demo Mode (Live Kafka)

High check-in burst rate, slower consult/dispense throughput, and an active room break so waiting queues build up and breach alert thresholds while patients and prescriptions are still waiting:

```powershell
python simulator.py --bootstrap-servers localhost:29092 --mode busy --bad-event-rate 0.10 --speed 2.0
```

Press `Ctrl+C` at any time to flush the Kafka producer and print a per-topic summary of valid, normalizable, and invalid events.

---

## CLI Options

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--bootstrap-servers` | `localhost:29092` | Kafka broker address(es) |
| `--mode` | `normal` | `normal` (balanced queues) or `busy` (queue surge & longer waits) |
| `--bad-event-rate` | `0.05` | Float `0.0`–`1.0` split evenly between NiFi-normalizable and invalid/rejectable events |
| `--speed` | `1.0` | Time-compression multiplier (`> 0`, e.g., `2.0` runs twice as fast) |
| `--dry-run` | `false` | Print generated `(topic, key, payload)` lines to stdout without connecting to Kafka |
| `--duration` | `0` | Run time in seconds (`0` runs continuously until `Ctrl+C`) |
| `--seed` | `None` | Optional integer PRNG seed for reproducible output |
