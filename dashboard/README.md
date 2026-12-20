# Real-Time Operations Dashboard (Phase 5)

Executive hospital operations command-center dashboard for **Project 17: Real-time Outpatient Clinic & Pharmacy Queue**, built with Streamlit, Plotly, Pandas, and PostgreSQL 16 (`psycopg2-binary`).

---

## Features & Layout

- **Command Center Header & Live Telemetry Sidebar:** Crisp clinical EHR light-mode shell (`#F8FAFC` / `#FFFFFF`, zero external font CDN dependencies via `static/theme.css`), pooled PostgreSQL 16 connectivity (`@st.cache_resource` `ThreadedConnectionPool`), lightweight `pg_stat_user_tables` health check shared across sidebar and main view (no full-table `COUNT(*)` per tick), configurable native `st.fragment` auto-refresh (`3s`, `5s`, `10s`, `Off`), Department & Pharmacy Counter filters, and read-only **Demo Controls** by default (`ENABLE_DASHBOARD_DB_RESET=true` opt-in).
- **Top KPI Strip (5 Clinical Cards):** Clinic Waiting Queue, Clinic Live Queue Wait (with visit-weighted 1m Completed Consult avg), Pharmacy Active Queue (`WAITING + DISPENSING`), Pharmacy Live Queue Wait (explicitly distinguishing global/counter-scoped 1m turnaround averages when a clinic department filter is active), and Active SLA Escalations (`CRITICAL` / `WARNING` / `resolved` breakdown).
- **Compact Single-Line SLA Status Banner:** Shows live green **SLA HEALTHY** status or red **SLA BREACH** breakdown by alert category directly above the navigation bar.
- **Lazy 5-View Switcher** (`st.segmented_control` / horizontal `st.radio` — only the active view executes SQL on each refresh tick):
  1. **Floor & Overview:** 5×2 consultation room status board (`ROOM-101`–`ROOM-502`) + side-by-side Department Waiting Queue and Pharmacy Counter Load (`WAITING` vs `DISPENSING`) charts with non-overlapping Spark SLA threshold lines.
  2. **Clinic Queue & Wait Times:** 1-minute windowed `avg_wait_seconds` and `avg_consult_seconds` time-series charts by department + filterable live `WAITING` / `IN_CONSULT` queue table with priority badges and real-time elapsed wait timers.
  3. **Pharmacy Queue & Turnaround:** Per-counter status cards (`PHARM-C1`–`PHARM-C3`), 1-minute windowed `avg_wait_seconds`, `avg_turnaround_seconds`, and throughput/queue charts + filterable live `WAITING` / `DISPENSING` prescription queue table.
  4. **SLA Alerts & Escalations:** Grouped SLA summary strip, filterable Active SLA Escalations table (`Domain`, `Severity`, `Alert Category`), and **Auto-Resolved Alerts Audit** lifecycle table (`triggered_at → resolved_at` with exact resolution duration).
  5. **Live Event Log:** Latest 20 cleaned rows from `clinic_events` and `pharmacy_events` side-by-side (with exact filtered/total counts queried only when this view is open) proving live Kafka → NiFi → Spark → PostgreSQL ingestion.

---

## Module Structure

```text
dashboard/
├── app.py                   # Slim Streamlit entrypoint, sidebar, lazy view switcher & safe reset guard
├── db.py                    # Pooled PostgreSQL query layer (@st.cache_resource ThreadedConnectionPool)
├── styles.py                # Thin compatibility facade re-exporting components
├── static/
│   └── theme.css            # Clinical light-mode stylesheet (100% offline system font stack)
├── components/
│   ├── formatting.py        # Palette tokens, HTML escaping, duration/UTC formatters, badges & panel headers
│   ├── theme.py             # CSS loader, Streamlit width wrappers & Plotly light-mode styling
│   ├── charts.py            # Plotly figure builders (queues, wait/consult/turnaround time-series)
│   ├── cards.py             # Sidebar health, command header, KPI strip, SLA banner, rooms & counter cards
│   └── tables.py            # Escaped HTML table renderers (queues, alerts & event logs)
├── views/
│   ├── overview.py          # Floor & Overview view
│   ├── clinic.py            # Clinic Queue & Wait Times view
│   ├── pharmacy.py          # Pharmacy Queue & Turnaround view
│   ├── alerts.py            # SLA Alerts & Escalations view
│   └── events.py            # Live Event Log view
├── .streamlit/config.toml
└── requirements.txt
```

---

## Setup & Running

### Windows (PowerShell)

Run from the repository root:

```powershell
python -m venv dashboard\.venv
.\dashboard\.venv\Scripts\python.exe -m pip install --upgrade pip
.\dashboard\.venv\Scripts\pip.exe install -r dashboard\requirements.txt
.\dashboard\.venv\Scripts\streamlit.exe run dashboard\app.py --server.port 8501
```

### Linux / macOS

Run from the repository root:

```bash
python3 -m venv dashboard/.venv
dashboard/.venv/bin/pip install --upgrade pip
dashboard/.venv/bin/pip install -r dashboard/requirements.txt
dashboard/.venv/bin/streamlit run dashboard/app.py --server.port 8501
```

Open **http://localhost:8501** in your browser.

---

## Environment Variable Configuration

All connection settings and SLA chart threshold lines default to the local Docker Compose stack (`infra/docker-compose.yml`) and Spark defaults (`spark/common/config.py`):

| Variable | Default | Description |
| :--- | :--- | :--- |
| `PGHOST` | `localhost` | PostgreSQL hostname |
| `PGPORT` | `5432` | PostgreSQL port (automatically falls back to `5433` if `PGPORT` is unset and a local host Postgres occupies `5432`) |
| `PGDATABASE` | `clinic_queue` | PostgreSQL database name |
| `PGUSER` | `admin` | PostgreSQL username |
| `PGPASSWORD` | `admin123` | PostgreSQL password |
| `CLINIC_WAIT_ALERT_SECONDS` | `10.0` | Clinic wait SLA reference line (seconds) |
| `CLINIC_DEPT_QUEUE_ALERT_THRESHOLD` | `5` | Department waiting queue SLA reference line |
| `PHARMACY_WAIT_ALERT_SECONDS` | `10.0` | Pharmacy wait SLA reference line (seconds) |
| `PHARMACY_QUEUE_ALERT_THRESHOLD` | `8` | Total pharmacy active queue SLA reference line |
| `PHARMACY_COUNTER_QUEUE_ALERT_THRESHOLD` | `4` | Per-counter pharmacy active queue SLA reference line |
| `ENABLE_DASHBOARD_DB_RESET` | `false` | Opt-in flag (`true`) to enable the Postgres-only **Reset Demo Tables** button in the sidebar (disabled by default; use `.\demo.ps1 reset` for full Postgres + Kafka + NiFi + Spark synchronization) |
