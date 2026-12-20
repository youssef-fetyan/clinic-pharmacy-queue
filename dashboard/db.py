"""PostgreSQL pooled query layer for Project 17 Operations Dashboard.

Connects to the local ``clinic_queue`` database using standard PostgreSQL
environment variables (``PGHOST``, ``PGPORT``, ``PGDATABASE``, ``PGUSER``,
``PGPASSWORD``) with project defaults matching ``infra/docker-compose.yml``
and SLA thresholds matching ``spark/common/config.py``.

All telemetry reads borrow UTC read-only connections from a thread-safe
``psycopg2.pool.ThreadedConnectionPool`` cached via ``@st.cache_resource``.
Destructive demo resets are disabled by default unless explicitly opted in via
``ENABLE_DASHBOARD_DB_RESET=true``.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterator, Optional, Sequence

import pandas as pd
import psycopg2
from psycopg2 import pool as pg_pool
from psycopg2.extensions import connection as PgConnection
from psycopg2.extensions import cursor as PgCursor

try:
    import streamlit as st
except ImportError:  # pragma-free fallback for non-Streamlit tooling
    st = None  # type: ignore[assignment]

logger = logging.getLogger(__name__)


# Canonical domain topology matching generator/models.py
CANONICAL_DEPARTMENTS: tuple[str, ...] = (
    "General Medicine",
    "Cardiology",
    "Pediatrics",
    "Orthopedics",
    "Dermatology",
)

CANONICAL_COUNTERS: tuple[str, ...] = (
    "PHARM-C1",
    "PHARM-C2",
    "PHARM-C3",
)

CANONICAL_ROOMS: tuple[tuple[str, str, str], ...] = (
    ("ROOM-101", "General Medicine", "DOC-01"),
    ("ROOM-102", "General Medicine", "DOC-02"),
    ("ROOM-201", "Cardiology", "DOC-03"),
    ("ROOM-202", "Cardiology", "DOC-04"),
    ("ROOM-301", "Pediatrics", "DOC-05"),
    ("ROOM-302", "Pediatrics", "DOC-06"),
    ("ROOM-401", "Orthopedics", "DOC-07"),
    ("ROOM-402", "Orthopedics", "DOC-08"),
    ("ROOM-501", "Dermatology", "DOC-09"),
    ("ROOM-502", "Dermatology", "DOC-10"),
)

COUNTER_PHARMACISTS: dict[str, str] = {
    "PHARM-C1": "PH-01",
    "PHARM-C2": "PH-02",
    "PHARM-C3": "PH-03",
}

RESET_DEMO_TABLES_SQL = (
    "TRUNCATE clinic_events, pharmacy_events, active_clinic_queue, "
    "active_pharmacy_queue, room_status, clinic_metrics, "
    "pharmacy_metrics, operational_alerts RESTART IDENTITY;"
)

# Shared alert scope SQL fragments used by both KPI summaries and alert tables
_ALERT_SCOPE_JOIN = """
LEFT JOIN active_pharmacy_queue apq
  ON oa.source_domain = 'PHARMACY'
 AND oa.alert_type = 'PHARMACY_RX_WAIT_DELAY'
 AND oa.entity_id = apq.prescription_id
"""

_ALERT_SCOPE_WHERE = """
(
    oa.source_domain <> 'CLINIC'
    OR %s::TEXT IS NULL
    OR oa.department = %s
)
AND (
    oa.source_domain <> 'PHARMACY'
    OR %s::TEXT IS NULL
    OR oa.entity_id = %s
    OR apq.counter_id = %s
)
AND (
    oa.source_domain <> 'PHARMACY'
    OR %s::TEXT IS NULL
    OR COALESCE(oa.department, apq.department) = %s
)
"""


def _alert_scope_params(
    dept: Optional[str], counter: Optional[str]
) -> tuple[Optional[str], ...]:
    return (dept, dept, counter, counter, counter, dept, dept)


# ---------------------------------------------------------------------------
# Environment Configuration Helpers
# ---------------------------------------------------------------------------


def _env_str(names: Sequence[str], default: str) -> str:
    for name in names:
        value = os.getenv(name)
        if value is not None and value.strip():
            return value.strip()
    return default


def _env_int(names: Sequence[str], default: int) -> int:
    for name in names:
        raw = os.getenv(name)
        if raw is not None and raw.strip():
            cleaned = raw.strip()
            try:
                return int(cleaned)
            except ValueError as exc:
                raise ValueError(
                    f"Invalid integer value for environment variable {name}={cleaned!r}"
                ) from exc
    return default


def _env_float(names: Sequence[str], default: float) -> float:
    for name in names:
        raw = os.getenv(name)
        if raw is not None and raw.strip():
            cleaned = raw.strip()
            try:
                return float(cleaned)
            except ValueError as exc:
                raise ValueError(
                    f"Invalid float value for environment variable {name}={cleaned!r}"
                ) from exc
    return default


def is_dashboard_db_reset_enabled() -> bool:
    """Return True only when ENABLE_DASHBOARD_DB_RESET is explicitly opted in."""
    raw = (os.getenv("ENABLE_DASHBOARD_DB_RESET") or "").strip().lower()
    return raw in ("1", "true", "yes")


@dataclass(frozen=True)
class DbSettings:
    """PostgreSQL connection settings for the dashboard."""

    host: str
    port: int
    database: str
    user: str
    password: str
    connect_timeout: int = 5
    port_explicit: bool = False


@dataclass(frozen=True)
class AlertThresholds:
    """Operational SLA thresholds mirroring spark/common/config.py."""

    clinic_wait_alert_seconds: float
    clinic_dept_queue_alert_threshold: int
    pharmacy_wait_alert_seconds: float
    pharmacy_queue_alert_threshold: int
    pharmacy_counter_queue_alert_threshold: int


def load_db_settings() -> DbSettings:
    """Load PostgreSQL connection settings from env vars with local defaults."""
    port_explicit = any(
        (os.getenv(k) or "").strip() for k in ("PGPORT", "PG_PORT")
    )
    return DbSettings(
        host=_env_str(("PGHOST", "PG_HOST"), "localhost"),
        port=_env_int(("PGPORT", "PG_PORT"), 5432),
        database=_env_str(("PGDATABASE", "PG_DATABASE"), "clinic_queue"),
        user=_env_str(("PGUSER", "PG_USER"), "admin"),
        password=_env_str(("PGPASSWORD", "PG_PASSWORD"), "admin123"),
        connect_timeout=_env_int(("PGCONNECT_TIMEOUT",), 5),
        port_explicit=port_explicit,
    )


def load_alert_thresholds() -> AlertThresholds:
    """Load alert thresholds matching spark/common/config.py defaults."""
    return AlertThresholds(
        clinic_wait_alert_seconds=_env_float(("CLINIC_WAIT_ALERT_SECONDS",), 10.0),
        clinic_dept_queue_alert_threshold=_env_int(
            ("CLINIC_DEPT_QUEUE_ALERT_THRESHOLD",), 5
        ),
        pharmacy_wait_alert_seconds=_env_float(("PHARMACY_WAIT_ALERT_SECONDS",), 10.0),
        pharmacy_queue_alert_threshold=_env_int(("PHARMACY_QUEUE_ALERT_THRESHOLD",), 8),
        pharmacy_counter_queue_alert_threshold=_env_int(
            ("PHARMACY_COUNTER_QUEUE_ALERT_THRESHOLD",), 4
        ),
    )


# ---------------------------------------------------------------------------
# Thread-Safe Connection Pooling & Port Fallback
# ---------------------------------------------------------------------------


def _candidate_ports(cfg: DbSettings) -> list[int]:
    """Return ordered PostgreSQL ports with 5433 fallback only when localhost:5432 is implicit."""
    if cfg.port_explicit or cfg.port != 5432 or cfg.host not in ("localhost", "127.0.0.1"):
        return [cfg.port]
    return [5432, 5433]


def _pg_connect_kwargs(cfg: DbSettings, port: int, *, readonly: bool) -> dict[str, Any]:
    options = (
        "-c timezone=UTC -c default_transaction_read_only=on"
        if readonly
        else "-c timezone=UTC"
    )
    return {
        "host": cfg.host,
        "port": port,
        "dbname": cfg.database,
        "user": cfg.user,
        "password": cfg.password,
        "connect_timeout": cfg.connect_timeout,
        "options": options,
    }


def _create_ro_pool(
    cfg: DbSettings, minconn: int = 1, maxconn: int = 10
) -> tuple[pg_pool.ThreadedConnectionPool, int]:
    """Probe candidate ports and build a read-only UTC ThreadedConnectionPool."""
    last_err: Optional[Exception] = None
    for port in _candidate_ports(cfg):
        pool: Optional[pg_pool.ThreadedConnectionPool] = None
        try:
            pool = pg_pool.ThreadedConnectionPool(
                minconn=minconn,
                maxconn=maxconn,
                **_pg_connect_kwargs(cfg, port, readonly=True),
            )
            conn = pool.getconn()
            try:
                conn.autocommit = True
            finally:
                pool.putconn(conn)
            with _FALLBACK_POOL_LOCK:
                _ACTIVE_RO_POOLS.add(pool)
            logger.info(
                "Initialized dashboard read-only PostgreSQL pool on %s:%d/%s",
                cfg.host,
                port,
                cfg.database,
            )
            return pool, port
        except psycopg2.Error as exc:
            last_err = exc
            if pool is not None and not pool.closed:
                try:
                    pool.closeall()
                except Exception:
                    pass
    if last_err is not None:
        raise last_err
    raise RuntimeError(
        f"No candidate PostgreSQL ports available for {cfg.host}:{cfg.port}/{cfg.database}"
    )


def _open_rw_connection(cfg: DbSettings) -> tuple[PgConnection, int]:
    """Open a short-lived read-write UTC connection solely for opted-in demo resets."""
    last_err: Optional[Exception] = None
    for port in _candidate_ports(cfg):
        try:
            conn = psycopg2.connect(**_pg_connect_kwargs(cfg, port, readonly=False))
            conn.set_session(readonly=False, autocommit=False)
            return conn, port
        except psycopg2.Error as exc:
            last_err = exc
    if last_err is not None:
        raise last_err
    raise RuntimeError(
        f"No candidate PostgreSQL ports available for {cfg.host}:{cfg.port}/{cfg.database}"
    )


_FALLBACK_POOL_LOCK = threading.Lock()
_FALLBACK_POOLS: dict[DbSettings, tuple[pg_pool.ThreadedConnectionPool, int]] = {}
_ACTIVE_RO_POOLS: set[pg_pool.ThreadedConnectionPool] = set()


def _is_streamlit_runtime() -> bool:
    if st is None:
        return False
    runtime = getattr(st, "runtime", None)
    exists_fn = getattr(runtime, "exists", None)
    return bool(callable(exists_fn) and exists_fn())


if st is not None:

    @st.cache_resource(show_spinner=False)
    def _cached_ro_pool(cfg: DbSettings) -> tuple[pg_pool.ThreadedConnectionPool, int]:
        return _create_ro_pool(cfg)

else:

    def _cached_ro_pool(cfg: DbSettings) -> tuple[pg_pool.ThreadedConnectionPool, int]:
        return _create_ro_pool(cfg)


def _get_ro_pool(cfg: DbSettings) -> tuple[pg_pool.ThreadedConnectionPool, int]:
    """Return the cached thread-safe read-only pool and its resolved port."""
    if _is_streamlit_runtime():
        pool, port = _cached_ro_pool(cfg)
        if pool.closed:
            _cached_ro_pool.clear()
            pool, port = _cached_ro_pool(cfg)
        return pool, port

    with _FALLBACK_POOL_LOCK:
        entry = _FALLBACK_POOLS.get(cfg)
        if entry is not None and not entry[0].closed:
            return entry
        entry = _create_ro_pool(cfg)
        _FALLBACK_POOLS[cfg] = entry
        return entry


def _clear_ro_pool_cache() -> None:
    with _FALLBACK_POOL_LOCK:
        pools_to_close = list(_ACTIVE_RO_POOLS)
        _ACTIVE_RO_POOLS.clear()
        for pool, _port in _FALLBACK_POOLS.values():
            if pool not in pools_to_close:
                pools_to_close.append(pool)
        _FALLBACK_POOLS.clear()
    for pool in pools_to_close:
        if not pool.closed:
            try:
                pool.closeall()
            except Exception:
                pass
    if _is_streamlit_runtime():
        _cached_ro_pool.clear()


@contextmanager
def get_connection(
    settings: Optional[DbSettings] = None,
) -> Iterator[tuple[PgConnection, int]]:
    """Borrow a pooled read-only UTC PostgreSQL connection and return it cleanly."""
    cfg = settings or load_db_settings()
    pool, active_port = _get_ro_pool(cfg)
    conn: Optional[PgConnection] = None
    broken = False
    try:
        conn = pool.getconn()
        while conn.closed:
            pool.putconn(conn, close=True)
            conn = None
            conn = pool.getconn()
        if not conn.autocommit:
            conn.autocommit = True
        yield conn, active_port
    except (psycopg2.OperationalError, psycopg2.InterfaceError):
        broken = True
        raise
    finally:
        if conn is not None:
            try:
                pool.putconn(conn, close=broken or bool(conn.closed))
            except Exception:
                logger.warning("Failed to return dashboard connection to pool", exc_info=True)


def _query_df(
    sql: str,
    params: Sequence[Any] = (),
    columns: Optional[Sequence[str]] = None,
    settings: Optional[DbSettings] = None,
) -> pd.DataFrame:
    """Execute a parameterized SELECT on a pooled connection and return a DataFrame."""
    for attempt in range(2):
        try:
            with get_connection(settings) as (conn, _port):
                with conn.cursor() as cur:
                    cur.execute(sql, params)
                    rows = cur.fetchall()
                    col_names = (
                        [desc[0] for desc in cur.description]
                        if cur.description is not None
                        else list(columns or [])
                    )
            break
        except (psycopg2.OperationalError, psycopg2.InterfaceError):
            if attempt == 1:
                raise
            logger.debug("Retrying dashboard query once after stale pooled connection error")
    if not rows:
        return pd.DataFrame(columns=list(columns or col_names))
    return pd.DataFrame(rows, columns=col_names)


def _normalize_filter(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    cleaned = value.strip()
    if not cleaned or cleaned.lower().startswith("all "):
        return None
    return cleaned


def reset_demo_tables(settings: Optional[DbSettings] = None) -> dict[str, Any]:
    """Truncate all 8 operational tables ONLY when ENABLE_DASHBOARD_DB_RESET=true."""
    cfg = settings or load_db_settings()
    if not is_dashboard_db_reset_enabled():
        return {
            "ok": False,
            "host": f"{cfg.host}:{cfg.port}/{cfg.database}",
            "error": (
                "Dashboard DB reset is disabled by default (ENABLE_DASHBOARD_DB_RESET != true). "
                "Run '.\\demo.ps1 reset' for a synchronized Postgres + Kafka + NiFi + Spark reset."
            ),
        }

    try:
        conn, active_port = _open_rw_connection(cfg)
        try:
            with conn.cursor() as cur:
                cur.execute(RESET_DEMO_TABLES_SQL)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
        clear_health_cache()
        return {
            "ok": True,
            "host": f"{cfg.host}:{active_port}/{cfg.database}",
            "error": None,
        }
    except Exception as exc:
        return {
            "ok": False,
            "host": f"{cfg.host}:{cfg.port}/{cfg.database}",
            "error": str(exc),
        }


# ---------------------------------------------------------------------------
# 1. Lightweight Pipeline Health (Zero Full-Table COUNT(*)) & Filter Discovery
# ---------------------------------------------------------------------------

_HEALTH_CACHE_LOCK = threading.Lock()
_HEALTH_CACHE: dict[DbSettings, tuple[float, dict[str, Any]]] = {}


def clear_health_cache() -> None:
    """Invalidate cached health snapshots (e.g., on manual refresh or reset)."""
    with _HEALTH_CACHE_LOCK:
        _HEALTH_CACHE.clear()


def check_db_health(
    settings: Optional[DbSettings] = None,
    cache_ttl_seconds: float = 2.0,
) -> dict[str, Any]:
    """Return lightweight database health and telemetry without full-table COUNT(*) scans.

    Uses ``pg_stat_user_tables.n_live_tup`` for O(1) estimated event counts and shares
    a short thread-safe TTL cache so sidebar and main-view fragments execute only one
    health query per refresh tick.
    """
    cfg = settings or load_db_settings()
    now_mono = time.monotonic()

    if cache_ttl_seconds > 0:
        with _HEALTH_CACHE_LOCK:
            cached = _HEALTH_CACHE.get(cfg)
            if cached is not None and (now_mono - cached[0]) < cache_ttl_seconds:
                return dict(cached[1])

    try:
        with get_connection(cfg) as (conn, active_port):
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        NOW() AT TIME ZONE 'UTC' AS server_time_utc,
                        COALESCE(
                            (SELECT n_live_tup::BIGINT FROM pg_stat_user_tables WHERE relname = 'clinic_events'),
                            0
                        ) AS clinic_events_est,
                        COALESCE(
                            (SELECT n_live_tup::BIGINT FROM pg_stat_user_tables WHERE relname = 'pharmacy_events'),
                            0
                        ) AS pharmacy_events_est,
                        COUNT(*)::INTEGER AS total_rooms,
                        COUNT(*) FILTER (WHERE status != 'OUT_OF_SERVICE')::INTEGER AS operational_rooms,
                        COUNT(*) FILTER (WHERE status = 'OCCUPIED')::INTEGER AS occupied_rooms,
                        COUNT(*) FILTER (WHERE status = 'AVAILABLE')::INTEGER AS available_rooms,
                        COUNT(*) FILTER (WHERE status = 'CLEANING')::INTEGER AS cleaning_rooms,
                        COUNT(*) FILTER (WHERE status = 'OUT_OF_SERVICE')::INTEGER AS out_of_service_rooms,
                        GREATEST(
                            (SELECT MAX(ingested_at) FROM clinic_events),
                            (SELECT MAX(ingested_at) FROM pharmacy_events)
                        ) AS latest_ingested_at
                    FROM room_status
                    """
                )
                row = cur.fetchone()
        server_utc = (
            row[0].replace(tzinfo=timezone.utc)
            if isinstance(row[0], datetime) and row[0].tzinfo is None
            else row[0]
        )
        result = {
            "connected": True,
            "host": f"{cfg.host}:{active_port}/{cfg.database}",
            "server_time_utc": server_utc or datetime.now(timezone.utc),
            "clinic_events_total": int(row[1] or 0),
            "pharmacy_events_total": int(row[2] or 0),
            "events_estimated": True,
            "total_rooms": int(row[3] or 0),
            "operational_rooms": int(row[4] or 0),
            "occupied_rooms": int(row[5] or 0),
            "available_rooms": int(row[6] or 0),
            "cleaning_rooms": int(row[7] or 0),
            "out_of_service_rooms": int(row[8] or 0),
            "latest_ingested_at": row[9],
            "error": None,
        }
    except Exception as exc:
        _clear_ro_pool_cache()
        result = {
            "connected": False,
            "host": f"{cfg.host}:{cfg.port}/{cfg.database}",
            "server_time_utc": datetime.now(timezone.utc),
            "clinic_events_total": 0,
            "pharmacy_events_total": 0,
            "events_estimated": True,
            "total_rooms": 0,
            "operational_rooms": 0,
            "occupied_rooms": 0,
            "available_rooms": 0,
            "cleaning_rooms": 0,
            "out_of_service_rooms": 0,
            "latest_ingested_at": None,
            "error": str(exc),
        }

    if cache_ttl_seconds > 0:
        with _HEALTH_CACHE_LOCK:
            _HEALTH_CACHE[cfg] = (time.monotonic(), dict(result))
    return result


def get_filter_options(settings: Optional[DbSettings] = None) -> dict[str, list[str]]:
    """Return sorted department and pharmacy counter filter values."""
    departments = list(CANONICAL_DEPARTMENTS)
    counters = list(CANONICAL_COUNTERS)
    try:
        with get_connection(settings) as (conn, _port):
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT DISTINCT department FROM (
                        SELECT department FROM room_status
                        UNION
                        SELECT department FROM active_clinic_queue
                        UNION
                        SELECT department FROM clinic_metrics
                    ) d
                    WHERE department IS NOT NULL
                    ORDER BY department
                    """
                )
                for (dept,) in cur.fetchall():
                    if dept not in departments:
                        departments.append(dept)

                cur.execute(
                    """
                    SELECT DISTINCT counter_id FROM (
                        SELECT counter_id FROM active_pharmacy_queue
                        UNION
                        SELECT counter_id FROM pharmacy_metrics
                    ) c
                    WHERE counter_id IS NOT NULL AND counter_id <> 'ALL'
                    ORDER BY counter_id
                    """
                )
                for (cid,) in cur.fetchall():
                    if cid not in counters:
                        counters.append(cid)
    except Exception as exc:
        logger.warning(
            "Failed to discover dynamic filter options from PostgreSQL; using canonical defaults: %s",
            exc,
        )
    return {"departments": departments, "counters": counters}


# ---------------------------------------------------------------------------
# 2. Top KPI Summary Strip (Modularized Helpers)
# ---------------------------------------------------------------------------


def _fetch_clinic_queue_kpis(cur: PgCursor, dept: Optional[str]) -> dict[str, Any]:
    cur.execute(
        """
        SELECT
            COUNT(*) FILTER (WHERE status = 'WAITING')::INTEGER AS waiting_count,
            COUNT(*) FILTER (WHERE status = 'IN_CONSULT')::INTEGER AS in_consult_count,
            COUNT(*) FILTER (WHERE status = 'COMPLETED')::INTEGER AS completed_total,
            AVG(
                GREATEST(
                    0.0,
                    EXTRACT(EPOCH FROM (NOW() - COALESCE(check_in_time, last_event_time)))
                )
            ) FILTER (WHERE status = 'WAITING') AS avg_live_wait_seconds,
            MAX(
                GREATEST(
                    0.0,
                    EXTRACT(EPOCH FROM (NOW() - COALESCE(check_in_time, last_event_time)))
                )
            ) FILTER (WHERE status = 'WAITING') AS max_live_wait_seconds
        FROM active_clinic_queue
        WHERE (%s::TEXT IS NULL OR department = %s)
        """,
        (dept, dept),
    )
    c_waiting, c_in_consult, c_completed, c_avg_live, c_max_live = cur.fetchone()

    cur.execute(
        """
        SELECT
            COUNT(*)::INTEGER AS rooms_total,
            COUNT(*) FILTER (WHERE status = 'OCCUPIED')::INTEGER AS rooms_occupied,
            COUNT(*) FILTER (WHERE status = 'AVAILABLE')::INTEGER AS rooms_available,
            COUNT(*) FILTER (WHERE status = 'CLEANING')::INTEGER AS rooms_cleaning,
            COUNT(*) FILTER (WHERE status = 'OUT_OF_SERVICE')::INTEGER AS rooms_out_of_service
        FROM room_status
        WHERE (%s::TEXT IS NULL OR department = %s)
        """,
        (dept, dept),
    )
    rooms_total, rooms_occupied, rooms_available, rooms_cleaning, rooms_oos = cur.fetchone()

    stale_in_consult = 0
    if int(rooms_total or 0) > 0 and int(c_in_consult or 0) > 0:
        cur.execute(
            """
            SELECT COUNT(*)::INTEGER
            FROM active_clinic_queue acq
            LEFT JOIN room_status rs
              ON rs.current_visit_id = acq.visit_id
             AND rs.status = 'OCCUPIED'
            WHERE acq.status = 'IN_CONSULT'
              AND (%s::TEXT IS NULL OR acq.department = %s)
              AND rs.room_id IS NULL
            """,
            (dept, dept),
        )
        stale_in_consult = int(cur.fetchone()[0] or 0)

    cur.execute(
        """
        SELECT COALESCE(MAX(cnt), 0)::INTEGER
        FROM (
            SELECT COUNT(*)::INTEGER AS cnt
            FROM active_clinic_queue
            WHERE status = 'WAITING'
              AND (%s::TEXT IS NULL OR department = %s)
            GROUP BY department
        ) sub
        """,
        (dept, dept),
    )
    c_max_dept_waiting = int(cur.fetchone()[0] or 0)

    return {
        "clinic_waiting_count": int(c_waiting or 0),
        "clinic_in_consult_count": int(c_in_consult or 0),
        "clinic_completed_total": int(c_completed or 0),
        "clinic_max_dept_waiting": c_max_dept_waiting,
        "clinic_avg_live_wait_seconds": float(c_avg_live) if c_avg_live is not None else None,
        "clinic_max_live_wait_seconds": float(c_max_live) if c_max_live is not None else None,
        "rooms_total": int(rooms_total or 0),
        "rooms_occupied": int(rooms_occupied or 0),
        "rooms_available": int(rooms_available or 0),
        "rooms_cleaning": int(rooms_cleaning or 0),
        "rooms_out_of_service": int(rooms_oos or 0),
        "stale_in_consult_count": stale_in_consult,
    }


def _fetch_clinic_window_kpis(cur: PgCursor, dept: Optional[str]) -> dict[str, Any]:
    """Fetch visit-weighted 1-minute completed clinic consultation and wait averages."""
    cur.execute(
        """
        WITH params AS (
            SELECT %s::TEXT AS dept
        ),
        latest_consult_win AS (
            SELECT MAX(cm.window_start) AS ws
            FROM clinic_metrics cm, params p
            WHERE cm.avg_consult_seconds IS NOT NULL
              AND (p.dept IS NULL OR cm.department = p.dept)
        ),
        latest_wait_win AS (
            SELECT MAX(cm.window_start) AS ws
            FROM clinic_metrics cm, params p
            WHERE cm.avg_wait_seconds IS NOT NULL
              AND (p.dept IS NULL OR cm.department = p.dept)
        )
        SELECT
            (
                SELECT
                    CASE
                        WHEN SUM(CASE WHEN cm.completed_consults > 0 THEN cm.completed_consults ELSE 0 END) > 0
                        THEN SUM(cm.avg_consult_seconds * GREATEST(cm.completed_consults, 1))
                             / SUM(GREATEST(cm.completed_consults, 1))
                        ELSE AVG(cm.avg_consult_seconds)
                    END
                FROM clinic_metrics cm, latest_consult_win lcw, params p
                WHERE cm.window_start = lcw.ws
                  AND cm.avg_consult_seconds IS NOT NULL
                  AND (p.dept IS NULL OR cm.department = p.dept)
            ) AS avg_consult_seconds,
            (
                SELECT COALESCE(SUM(cm.completed_consults), 0)::INTEGER
                FROM clinic_metrics cm, latest_consult_win lcw, params p
                WHERE cm.window_start = lcw.ws
                  AND (p.dept IS NULL OR cm.department = p.dept)
            ) AS window_completed_consults,
            (
                SELECT
                    CASE
                        WHEN SUM(CASE WHEN cm.completed_consults > 0 THEN cm.completed_consults ELSE 0 END) > 0
                        THEN SUM(cm.avg_wait_seconds * GREATEST(cm.completed_consults, 1))
                             / SUM(GREATEST(cm.completed_consults, 1))
                        ELSE AVG(cm.avg_wait_seconds)
                    END
                FROM clinic_metrics cm, latest_wait_win lww, params p
                WHERE cm.window_start = lww.ws
                  AND cm.avg_wait_seconds IS NOT NULL
                  AND (p.dept IS NULL OR cm.department = p.dept)
            ) AS avg_clinic_wait_seconds,
            (SELECT ws FROM latest_consult_win) AS consult_window_start
        """,
        (dept,),
    )
    avg_consult, win_completed, avg_wait, consult_ws = cur.fetchone()
    return {
        "avg_consult_seconds": float(avg_consult) if avg_consult is not None else None,
        "avg_clinic_wait_seconds": float(avg_wait) if avg_wait is not None else None,
        "window_completed_consults": int(win_completed or 0),
        "consult_window_start": consult_ws,
    }


def _fetch_pharmacy_queue_kpis(
    cur: PgCursor, counter: Optional[str], dept: Optional[str]
) -> dict[str, Any]:
    cur.execute(
        """
        SELECT
            COUNT(*) FILTER (WHERE status = 'WAITING')::INTEGER AS waiting_count,
            COUNT(*) FILTER (WHERE status = 'DISPENSING')::INTEGER AS dispensing_count,
            COUNT(*) FILTER (WHERE status IN ('WAITING', 'DISPENSING'))::INTEGER AS active_count,
            COUNT(*) FILTER (WHERE status = 'DISPENSED')::INTEGER AS dispensed_total,
            AVG(
                GREATEST(
                    0.0,
                    EXTRACT(
                        EPOCH FROM (
                            NOW() - COALESCE(rx_received_time, dispense_start_time, last_event_time)
                        )
                    )
                )
            ) FILTER (WHERE status IN ('WAITING', 'DISPENSING')) AS avg_live_wait_seconds,
            MAX(
                GREATEST(
                    0.0,
                    EXTRACT(
                        EPOCH FROM (
                            NOW() - COALESCE(rx_received_time, dispense_start_time, last_event_time)
                        )
                    )
                )
            ) FILTER (WHERE status IN ('WAITING', 'DISPENSING')) AS max_live_wait_seconds
        FROM active_pharmacy_queue
        WHERE (%s::TEXT IS NULL OR counter_id = %s)
          AND (%s::TEXT IS NULL OR department = %s)
        """,
        (counter, counter, dept, dept),
    )
    p_wait, p_disp, p_active, p_done, p_avg_live, p_max_live = cur.fetchone()

    cur.execute(
        """
        SELECT COALESCE(MAX(cnt), 0)::INTEGER
        FROM (
            SELECT COUNT(*)::INTEGER AS cnt
            FROM active_pharmacy_queue
            WHERE status IN ('WAITING', 'DISPENSING')
              AND (%s::TEXT IS NULL OR counter_id = %s)
              AND (%s::TEXT IS NULL OR department = %s)
            GROUP BY counter_id
        ) sub
        """,
        (counter, counter, dept, dept),
    )
    p_max_counter = int(cur.fetchone()[0] or 0)

    return {
        "pharmacy_waiting_count": int(p_wait or 0),
        "pharmacy_dispensing_count": int(p_disp or 0),
        "pharmacy_active_queue": int(p_active or 0),
        "pharmacy_max_counter_active": p_max_counter,
        "pharmacy_dispensed_total": int(p_done or 0),
        "pharmacy_avg_live_wait_seconds": float(p_avg_live) if p_avg_live is not None else None,
        "pharmacy_max_live_wait_seconds": float(p_max_live) if p_max_live is not None else None,
    }


def _fetch_pharmacy_window_kpis(
    cur: PgCursor, metric_counter: str
) -> dict[str, Any]:
    cur.execute(
        """
        WITH params AS (
            SELECT %s::TEXT AS cid
        ),
        latest_turn_win AS (
            SELECT MAX(pm.window_start) AS ws
            FROM pharmacy_metrics pm, params p
            WHERE pm.counter_id = p.cid
              AND pm.avg_turnaround_seconds IS NOT NULL
        ),
        latest_wait_win AS (
            SELECT MAX(pm.window_start) AS ws
            FROM pharmacy_metrics pm, params p
            WHERE pm.counter_id = p.cid
              AND pm.avg_wait_seconds IS NOT NULL
        )
        SELECT
            (
                SELECT pm.avg_turnaround_seconds
                FROM pharmacy_metrics pm, latest_turn_win ltw, params p
                WHERE pm.counter_id = p.cid AND pm.window_start = ltw.ws
                LIMIT 1
            ) AS avg_turnaround_seconds,
            (
                SELECT COALESCE(pm.dispensed_count, 0)::INTEGER
                FROM pharmacy_metrics pm, latest_turn_win ltw, params p
                WHERE pm.counter_id = p.cid AND pm.window_start = ltw.ws
                LIMIT 1
            ) AS window_dispensed_count,
            (
                SELECT pm.avg_wait_seconds
                FROM pharmacy_metrics pm, latest_wait_win lww, params p
                WHERE pm.counter_id = p.cid AND pm.window_start = lww.ws
                LIMIT 1
            ) AS avg_pharmacy_wait_seconds,
            (SELECT ws FROM latest_turn_win) AS turnaround_window_start
        """,
        (metric_counter,),
    )
    avg_turn, win_disp, avg_wait, rx_ws = cur.fetchone()
    return {
        "avg_rx_turnaround_seconds": float(avg_turn) if avg_turn is not None else None,
        "avg_pharmacy_wait_seconds": float(avg_wait) if avg_wait is not None else None,
        "window_dispensed_count": int(win_disp or 0),
        "turnaround_window_start": rx_ws,
    }


def _fetch_alert_summary_kpis(
    cur: PgCursor, dept: Optional[str], counter: Optional[str]
) -> dict[str, Any]:
    sql = f"""
        SELECT
            COUNT(*) FILTER (WHERE oa.is_active = TRUE)::INTEGER AS active_total,
            COUNT(*) FILTER (WHERE oa.is_active = TRUE AND oa.severity = 'CRITICAL')::INTEGER AS critical_cnt,
            COUNT(*) FILTER (WHERE oa.is_active = TRUE AND oa.severity = 'WARNING')::INTEGER AS warning_cnt,
            COUNT(*) FILTER (WHERE oa.is_active = TRUE AND oa.severity = 'INFO')::INTEGER AS info_cnt,
            COUNT(*) FILTER (WHERE oa.is_active = FALSE)::INTEGER AS resolved_cnt,
            COUNT(*) FILTER (WHERE oa.is_active = TRUE AND oa.alert_type = 'CLINIC_PATIENT_WAIT_DELAY')::INTEGER AS clinic_wait_cnt,
            COUNT(*) FILTER (WHERE oa.is_active = TRUE AND oa.alert_type = 'CLINIC_DEPT_QUEUE_HIGH')::INTEGER AS dept_queue_cnt,
            COUNT(*) FILTER (WHERE oa.is_active = TRUE AND oa.alert_type = 'PHARMACY_RX_WAIT_DELAY')::INTEGER AS rx_wait_cnt,
            COUNT(*) FILTER (WHERE oa.is_active = TRUE AND oa.alert_type = 'PHARMACY_QUEUE_HIGH')::INTEGER AS rx_queue_cnt,
            COUNT(*) FILTER (
                WHERE oa.is_active = TRUE
                  AND oa.alert_type NOT IN (
                      'CLINIC_PATIENT_WAIT_DELAY',
                      'CLINIC_DEPT_QUEUE_HIGH',
                      'PHARMACY_RX_WAIT_DELAY',
                      'PHARMACY_QUEUE_HIGH'
                  )
            )::INTEGER AS other_cnt
        FROM operational_alerts oa
        {_ALERT_SCOPE_JOIN}
        WHERE {_ALERT_SCOPE_WHERE}
    """
    cur.execute(sql, _alert_scope_params(dept, counter))
    (
        a_total,
        a_crit,
        a_warn,
        a_info,
        a_resolved,
        a_clinic_wait,
        a_dept_queue,
        a_rx_wait,
        a_rx_queue,
        a_other,
    ) = cur.fetchone()
    return {
        "active_alerts_total": int(a_total or 0),
        "critical_alerts_count": int(a_crit or 0),
        "warning_alerts_count": int(a_warn or 0),
        "info_alerts_count": int(a_info or 0),
        "resolved_alerts_count": int(a_resolved or 0),
        "alert_clinic_wait_count": int(a_clinic_wait or 0),
        "alert_dept_queue_count": int(a_dept_queue or 0),
        "alert_rx_wait_count": int(a_rx_wait or 0),
        "alert_rx_queue_count": int(a_rx_queue or 0),
        "alert_other_count": int(a_other or 0),
    }


def get_kpi_summary(
    department: Optional[str] = None,
    counter_id: Optional[str] = None,
    settings: Optional[DbSettings] = None,
) -> dict[str, Any]:
    """Fetch headline operational KPIs using a single pooled read-only connection."""
    dept = _normalize_filter(department)
    counter = _normalize_filter(counter_id)
    metric_counter = counter if counter is not None else "ALL"

    summary: dict[str, Any] = {}
    with get_connection(settings) as (conn, _port):
        with conn.cursor() as cur:
            summary.update(_fetch_clinic_queue_kpis(cur, dept))
            summary.update(_fetch_clinic_window_kpis(cur, dept))
            summary.update(_fetch_pharmacy_queue_kpis(cur, counter, dept))
            summary.update(_fetch_pharmacy_window_kpis(cur, metric_counter))
            summary.update(_fetch_alert_summary_kpis(cur, dept, counter))
    return summary


# ---------------------------------------------------------------------------
# 3. Operational Alerts (Active & Auto-Resolved)
# ---------------------------------------------------------------------------


def get_operational_alerts(
    is_active: bool = True,
    department: Optional[str] = None,
    counter_id: Optional[str] = None,
    source_domain: Optional[str] = None,
    severity: Optional[str] = None,
    alert_type: Optional[str] = None,
    limit: int = 50,
    settings: Optional[DbSettings] = None,
) -> pd.DataFrame:
    """Return active or recently auto-resolved operational alerts."""
    dept = _normalize_filter(department)
    counter = _normalize_filter(counter_id)
    domain = _normalize_filter(source_domain)
    sev = _normalize_filter(severity)
    atype = _normalize_filter(alert_type)

    order_clause = (
        """
        CASE oa.severity
            WHEN 'CRITICAL' THEN 1
            WHEN 'WARNING' THEN 2
            ELSE 3
        END ASC,
        oa.actual_value DESC,
        oa.triggered_at DESC
        """
        if is_active
        else "oa.resolved_at DESC NULLS LAST, oa.triggered_at DESC"
    )

    sql = f"""
        SELECT
            oa.alert_id,
            oa.alert_key,
            oa.source_domain,
            oa.alert_type,
            oa.severity,
            oa.entity_id,
            oa.department,
            COALESCE(apq.counter_id, CASE WHEN oa.entity_id LIKE 'PHARM-%%' THEN oa.entity_id END) AS counter_id,
            oa.threshold_value,
            oa.actual_value,
            oa.message,
            oa.triggered_at,
            oa.resolved_at,
            oa.is_active,
            oa.updated_at,
            GREATEST(
                0.0,
                EXTRACT(
                    EPOCH FROM (
                        COALESCE(oa.resolved_at, NOW()) - oa.triggered_at
                    )
                )
            ) AS duration_seconds
        FROM operational_alerts oa
        {_ALERT_SCOPE_JOIN}
        WHERE oa.is_active = %s
          AND (%s::TEXT IS NULL OR oa.source_domain = %s)
          AND (%s::TEXT IS NULL OR oa.severity = %s)
          AND (%s::TEXT IS NULL OR oa.alert_type = %s)
          AND {_ALERT_SCOPE_WHERE}
        ORDER BY {order_clause}
        LIMIT %s
    """

    cols = [
        "alert_id",
        "alert_key",
        "source_domain",
        "alert_type",
        "severity",
        "entity_id",
        "department",
        "counter_id",
        "threshold_value",
        "actual_value",
        "message",
        "triggered_at",
        "resolved_at",
        "is_active",
        "updated_at",
        "duration_seconds",
    ]
    params: tuple[Any, ...] = (
        is_active,
        domain,
        domain,
        sev,
        sev,
        atype,
        atype,
        *_alert_scope_params(dept, counter),
        limit,
    )
    return _query_df(sql, params, columns=cols, settings=settings)


# ---------------------------------------------------------------------------
# 4. Overview & Live Floor Queries
# ---------------------------------------------------------------------------


def get_room_status(
    department: Optional[str] = None,
    settings: Optional[DbSettings] = None,
) -> pd.DataFrame:
    """Return live state for consultation rooms with active visit context."""
    dept = _normalize_filter(department)
    sql = """
        SELECT
            rs.room_id,
            rs.department,
            rs.status,
            rs.doctor_id,
            rs.current_visit_id,
            acq.patient_id AS active_patient_id,
            acq.priority AS active_priority,
            acq.consult_start_time,
            rs.last_event_time,
            rs.updated_at
        FROM room_status rs
        LEFT JOIN active_clinic_queue acq
          ON rs.current_visit_id IS NOT NULL
         AND rs.current_visit_id = acq.visit_id
        WHERE (%s::TEXT IS NULL OR rs.department = %s)
        ORDER BY rs.room_id ASC
    """
    cols = [
        "room_id",
        "department",
        "status",
        "doctor_id",
        "current_visit_id",
        "active_patient_id",
        "active_priority",
        "consult_start_time",
        "last_event_time",
        "updated_at",
    ]
    return _query_df(sql, (dept, dept), columns=cols, settings=settings)


def get_department_queue_snapshot(
    department: Optional[str] = None,
    settings: Optional[DbSettings] = None,
) -> pd.DataFrame:
    """Return live waiting & in-consult patient counts per department."""
    dept = _normalize_filter(department)
    sql = """
        SELECT
            department,
            COUNT(*) FILTER (WHERE status = 'WAITING')::INTEGER AS waiting_count,
            COUNT(*) FILTER (WHERE status = 'IN_CONSULT')::INTEGER AS in_consult_count,
            AVG(
                GREATEST(
                    0.0,
                    EXTRACT(EPOCH FROM (NOW() - COALESCE(check_in_time, last_event_time)))
                )
            ) FILTER (WHERE status = 'WAITING') AS avg_live_wait_seconds,
            MAX(
                GREATEST(
                    0.0,
                    EXTRACT(EPOCH FROM (NOW() - COALESCE(check_in_time, last_event_time)))
                )
            ) FILTER (WHERE status = 'WAITING') AS max_live_wait_seconds
        FROM active_clinic_queue
        WHERE (%s::TEXT IS NULL OR department = %s)
        GROUP BY department
        ORDER BY department ASC
    """
    cols = [
        "department",
        "waiting_count",
        "in_consult_count",
        "avg_live_wait_seconds",
        "max_live_wait_seconds",
    ]
    df = _query_df(sql, (dept, dept), columns=cols, settings=settings)

    target_depts = [dept] if dept else list(CANONICAL_DEPARTMENTS)
    existing = set(df["department"].tolist()) if not df.empty else set()
    missing_rows = [
        {
            "department": d,
            "waiting_count": 0,
            "in_consult_count": 0,
            "avg_live_wait_seconds": None,
            "max_live_wait_seconds": None,
        }
        for d in target_depts
        if d not in existing
    ]
    if missing_rows:
        missing_df = pd.DataFrame(missing_rows, columns=cols)
        df = missing_df if df.empty else pd.concat([df, missing_df], ignore_index=True)

    dept_order = {name: idx for idx, name in enumerate(CANONICAL_DEPARTMENTS)}
    df["_sort"] = df["department"].map(lambda x: dept_order.get(x, 999))
    df = df.sort_values(["_sort", "department"]).drop(columns=["_sort"]).reset_index(drop=True)
    df["waiting_count"] = df["waiting_count"].fillna(0).astype(int)
    df["in_consult_count"] = df["in_consult_count"].fillna(0).astype(int)
    return df


def get_pharmacy_counter_snapshot(
    counter_id: Optional[str] = None,
    department: Optional[str] = None,
    settings: Optional[DbSettings] = None,
) -> pd.DataFrame:
    """Return live WAITING vs DISPENSING load per pharmacy counter."""
    counter = _normalize_filter(counter_id)
    dept = _normalize_filter(department)
    sql = """
        SELECT
            counter_id,
            COUNT(*) FILTER (WHERE status = 'WAITING')::INTEGER AS waiting_count,
            COUNT(*) FILTER (WHERE status = 'DISPENSING')::INTEGER AS dispensing_count,
            COUNT(*) FILTER (WHERE status IN ('WAITING', 'DISPENSING'))::INTEGER AS total_active,
            COUNT(*) FILTER (WHERE status = 'DISPENSED')::INTEGER AS dispensed_total,
            MAX(pharmacist_id) FILTER (WHERE status = 'DISPENSING') AS active_pharmacist_id,
            MAX(pharmacist_id) AS last_pharmacist_id,
            AVG(
                GREATEST(
                    0.0,
                    EXTRACT(EPOCH FROM (NOW() - COALESCE(rx_received_time, dispense_start_time, last_event_time)))
                )
            ) FILTER (WHERE status IN ('WAITING', 'DISPENSING')) AS avg_live_wait_seconds,
            MAX(
                GREATEST(
                    0.0,
                    EXTRACT(EPOCH FROM (NOW() - COALESCE(rx_received_time, dispense_start_time, last_event_time)))
                )
            ) FILTER (WHERE status IN ('WAITING', 'DISPENSING')) AS max_live_wait_seconds,
            MAX(
                GREATEST(
                    0.0,
                    EXTRACT(EPOCH FROM (NOW() - COALESCE(rx_received_time, last_event_time)))
                )
            ) FILTER (WHERE status = 'WAITING') AS max_waiting_seconds,
            MAX(last_event_time) AS last_event_time
        FROM active_pharmacy_queue
        WHERE (%s::TEXT IS NULL OR counter_id = %s)
          AND (%s::TEXT IS NULL OR department = %s)
        GROUP BY counter_id
        ORDER BY counter_id ASC
    """
    cols = [
        "counter_id",
        "waiting_count",
        "dispensing_count",
        "total_active",
        "dispensed_total",
        "active_pharmacist_id",
        "last_pharmacist_id",
        "avg_live_wait_seconds",
        "max_live_wait_seconds",
        "max_waiting_seconds",
        "last_event_time",
    ]
    df = _query_df(sql, (counter, counter, dept, dept), columns=cols, settings=settings)

    target_counters = [counter] if counter else list(CANONICAL_COUNTERS)
    existing = set(df["counter_id"].tolist()) if not df.empty else set()
    missing_rows = [
        {
            "counter_id": cid,
            "waiting_count": 0,
            "dispensing_count": 0,
            "total_active": 0,
            "dispensed_total": 0,
            "active_pharmacist_id": None,
            "last_pharmacist_id": COUNTER_PHARMACISTS.get(cid),
            "avg_live_wait_seconds": None,
            "max_live_wait_seconds": None,
            "max_waiting_seconds": None,
            "last_event_time": None,
        }
        for cid in target_counters
        if cid not in existing
    ]
    if missing_rows:
        missing_df = pd.DataFrame(missing_rows, columns=cols)
        df = missing_df if df.empty else pd.concat([df, missing_df], ignore_index=True)

    df = df.sort_values("counter_id").reset_index(drop=True)
    for col in ("waiting_count", "dispensing_count", "total_active", "dispensed_total"):
        df[col] = df[col].fillna(0).astype(int)
    return df


# ---------------------------------------------------------------------------
# 5. Clinic Analytics & Live Queue Queries
# ---------------------------------------------------------------------------


def get_clinic_metrics_timeseries(
    department: Optional[str] = None,
    limit_windows: int = 45,
    settings: Optional[DbSettings] = None,
) -> pd.DataFrame:
    """Return 1-minute tumbling-window clinic metrics ordered chronologically."""
    dept = _normalize_filter(department)
    sql = """
        WITH recent_windows AS (
            SELECT DISTINCT window_start
            FROM clinic_metrics
            WHERE (%s::TEXT IS NULL OR department = %s)
            ORDER BY window_start DESC
            LIMIT %s
        )
        SELECT
            cm.window_start,
            cm.window_end,
            cm.department,
            cm.avg_wait_seconds,
            cm.avg_consult_seconds,
            cm.completed_consults,
            cm.current_waiting_count
        FROM clinic_metrics cm
        INNER JOIN recent_windows rw ON cm.window_start = rw.window_start
        WHERE (%s::TEXT IS NULL OR cm.department = %s)
        ORDER BY cm.window_start ASC, cm.department ASC
    """
    cols = [
        "window_start",
        "window_end",
        "department",
        "avg_wait_seconds",
        "avg_consult_seconds",
        "completed_consults",
        "current_waiting_count",
    ]
    return _query_df(
        sql,
        (dept, dept, limit_windows, dept, dept),
        columns=cols,
        settings=settings,
    )


def get_active_clinic_queue(
    department: Optional[str] = None,
    status_filter: Optional[str] = None,
    priority_filter: Optional[str] = None,
    limit: int = 100,
    settings: Optional[DbSettings] = None,
) -> pd.DataFrame:
    """Return active clinic visits (WAITING / IN_CONSULT) with real-time wait timers."""
    dept = _normalize_filter(department)
    st_f = _normalize_filter(status_filter)
    pr_f = _normalize_filter(priority_filter)
    sql = """
        WITH room_check AS (
            SELECT COUNT(*)::INTEGER AS total_rooms
            FROM room_status
            WHERE (%s::TEXT IS NULL OR department = %s)
        )
        SELECT
            acq.visit_id,
            acq.patient_id,
            acq.department,
            acq.priority,
            acq.status,
            acq.room_id,
            acq.doctor_id,
            acq.check_in_time,
            acq.consult_start_time,
            CASE
                WHEN acq.status = 'WAITING' THEN
                    GREATEST(
                        0.0,
                        EXTRACT(EPOCH FROM (NOW() - COALESCE(acq.check_in_time, acq.last_event_time)))
                    )
                ELSE acq.wait_seconds
            END AS elapsed_wait_seconds,
            CASE
                WHEN acq.status = 'IN_CONSULT' AND acq.consult_start_time IS NOT NULL THEN
                    GREATEST(0.0, EXTRACT(EPOCH FROM (NOW() - acq.consult_start_time)))
                ELSE acq.consult_seconds
            END AS elapsed_consult_seconds,
            (
                acq.status = 'IN_CONSULT'
                AND rc.total_rooms > 0
                AND rs.room_id IS NULL
            ) AS is_stale_consult,
            acq.last_event_time
        FROM active_clinic_queue acq
        CROSS JOIN room_check rc
        LEFT JOIN room_status rs
          ON rs.current_visit_id = acq.visit_id
         AND rs.status = 'OCCUPIED'
        WHERE acq.status IN ('WAITING', 'IN_CONSULT')
          AND (%s::TEXT IS NULL OR acq.department = %s)
          AND (%s::TEXT IS NULL OR acq.status = %s)
          AND (%s::TEXT IS NULL OR acq.priority = %s)
        ORDER BY
            CASE acq.status WHEN 'WAITING' THEN 1 ELSE 2 END ASC,
            CASE acq.priority WHEN 'CRITICAL' THEN 1 WHEN 'URGENT' THEN 2 ELSE 3 END ASC,
            COALESCE(acq.check_in_time, acq.last_event_time) ASC
        LIMIT %s
    """
    cols = [
        "visit_id",
        "patient_id",
        "department",
        "priority",
        "status",
        "room_id",
        "doctor_id",
        "check_in_time",
        "consult_start_time",
        "elapsed_wait_seconds",
        "elapsed_consult_seconds",
        "is_stale_consult",
        "last_event_time",
    ]
    return _query_df(
        sql,
        (dept, dept, dept, dept, st_f, st_f, pr_f, pr_f, limit),
        columns=cols,
        settings=settings,
    )


# ---------------------------------------------------------------------------
# 6. Pharmacy Analytics & Live Queue Queries
# ---------------------------------------------------------------------------


def get_pharmacy_metrics_timeseries(
    counter_id: Optional[str] = None,
    limit_windows: int = 45,
    settings: Optional[DbSettings] = None,
) -> pd.DataFrame:
    """Return 1-minute tumbling-window pharmacy metrics ordered chronologically."""
    counter = _normalize_filter(counter_id)
    sql = """
        WITH recent_windows AS (
            SELECT DISTINCT window_start
            FROM pharmacy_metrics
            WHERE (%s::TEXT IS NULL OR counter_id = %s)
            ORDER BY window_start DESC
            LIMIT %s
        )
        SELECT
            pm.window_start,
            pm.window_end,
            pm.counter_id,
            pm.avg_wait_seconds,
            pm.avg_turnaround_seconds,
            pm.dispensed_count,
            pm.current_queue_length
        FROM pharmacy_metrics pm
        INNER JOIN recent_windows rw ON pm.window_start = rw.window_start
        WHERE (%s::TEXT IS NULL OR pm.counter_id = %s)
        ORDER BY pm.window_start ASC, pm.counter_id ASC
    """
    cols = [
        "window_start",
        "window_end",
        "counter_id",
        "avg_wait_seconds",
        "avg_turnaround_seconds",
        "dispensed_count",
        "current_queue_length",
    ]
    return _query_df(
        sql,
        (counter, counter, limit_windows, counter, counter),
        columns=cols,
        settings=settings,
    )


def get_active_pharmacy_queue(
    counter_id: Optional[str] = None,
    department: Optional[str] = None,
    status_filter: Optional[str] = None,
    priority_filter: Optional[str] = None,
    limit: int = 100,
    settings: Optional[DbSettings] = None,
) -> pd.DataFrame:
    """Return active prescriptions (WAITING / DISPENSING) with real-time wait timers."""
    counter = _normalize_filter(counter_id)
    dept = _normalize_filter(department)
    st_f = _normalize_filter(status_filter)
    pr_f = _normalize_filter(priority_filter)
    sql = """
        SELECT
            prescription_id,
            patient_id,
            visit_id,
            department,
            counter_id,
            pharmacist_id,
            priority,
            item_count,
            status,
            rx_received_time,
            dispense_start_time,
            CASE
                WHEN status = 'WAITING' THEN
                    GREATEST(
                        0.0,
                        EXTRACT(EPOCH FROM (NOW() - COALESCE(rx_received_time, last_event_time)))
                    )
                ELSE
                    GREATEST(
                        0.0,
                        EXTRACT(EPOCH FROM (NOW() - COALESCE(rx_received_time, dispense_start_time, last_event_time)))
                    )
            END AS elapsed_wait_seconds,
            last_event_time
        FROM active_pharmacy_queue
        WHERE status IN ('WAITING', 'DISPENSING')
          AND (%s::TEXT IS NULL OR counter_id = %s)
          AND (%s::TEXT IS NULL OR department = %s)
          AND (%s::TEXT IS NULL OR status = %s)
          AND (%s::TEXT IS NULL OR priority = %s)
        ORDER BY
            CASE status WHEN 'WAITING' THEN 1 ELSE 2 END ASC,
            CASE priority WHEN 'CRITICAL' THEN 1 WHEN 'URGENT' THEN 2 ELSE 3 END ASC,
            COALESCE(rx_received_time, dispense_start_time, last_event_time) ASC
        LIMIT %s
    """
    cols = [
        "prescription_id",
        "patient_id",
        "visit_id",
        "department",
        "counter_id",
        "pharmacist_id",
        "priority",
        "item_count",
        "status",
        "rx_received_time",
        "dispense_start_time",
        "elapsed_wait_seconds",
        "last_event_time",
    ]
    return _query_df(
        sql,
        (counter, counter, dept, dept, st_f, st_f, pr_f, pr_f, limit),
        columns=cols,
        settings=settings,
    )


# ---------------------------------------------------------------------------
# 7. Live Cleaned Event Streams (Executed Only on Live Event Log View)
# ---------------------------------------------------------------------------


def get_recent_clinic_events(
    department: Optional[str] = None,
    limit: int = 20,
    settings: Optional[DbSettings] = None,
) -> pd.DataFrame:
    """Return latest cleaned clinic events persisted by Spark."""
    dept = _normalize_filter(department)
    sql = """
        SELECT
            event_time,
            ingested_at,
            event_type,
            department,
            visit_id,
            patient_id,
            room_id,
            doctor_id,
            priority,
            status,
            outcome
        FROM clinic_events
        WHERE (%s::TEXT IS NULL OR department = %s)
        ORDER BY event_time DESC, ingested_at DESC
        LIMIT %s
    """
    cols = [
        "event_time",
        "ingested_at",
        "event_type",
        "department",
        "visit_id",
        "patient_id",
        "room_id",
        "doctor_id",
        "priority",
        "status",
        "outcome",
    ]
    return _query_df(sql, (dept, dept, limit), columns=cols, settings=settings)


def get_recent_pharmacy_events(
    counter_id: Optional[str] = None,
    department: Optional[str] = None,
    limit: int = 20,
    settings: Optional[DbSettings] = None,
) -> pd.DataFrame:
    """Return latest cleaned pharmacy events persisted by Spark."""
    counter = _normalize_filter(counter_id)
    dept = _normalize_filter(department)
    sql = """
        SELECT
            event_time,
            ingested_at,
            event_type,
            counter_id,
            prescription_id,
            patient_id,
            visit_id,
            department,
            pharmacist_id,
            priority,
            item_count
        FROM pharmacy_events
        WHERE (%s::TEXT IS NULL OR counter_id = %s)
          AND (%s::TEXT IS NULL OR department = %s)
        ORDER BY event_time DESC, ingested_at DESC
        LIMIT %s
    """
    cols = [
        "event_time",
        "ingested_at",
        "event_type",
        "counter_id",
        "prescription_id",
        "patient_id",
        "visit_id",
        "department",
        "pharmacist_id",
        "priority",
        "item_count",
    ]
    return _query_df(sql, (counter, counter, dept, dept, limit), columns=cols, settings=settings)


def get_filtered_event_counts(
    department: Optional[str] = None,
    counter_id: Optional[str] = None,
    settings: Optional[DbSettings] = None,
) -> dict[str, int]:
    """Return exact persisted event counts (filtered and overall) for the Live Event Log view."""
    dept = _normalize_filter(department)
    counter = _normalize_filter(counter_id)
    with get_connection(settings) as (conn, _port):
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    (
                        SELECT COUNT(*)::BIGINT
                        FROM clinic_events
                        WHERE (%s::TEXT IS NULL OR department = %s)
                    ) AS clinic_filtered_total,
                    (
                        SELECT COUNT(*)::BIGINT FROM clinic_events
                    ) AS clinic_exact_total,
                    (
                        SELECT COUNT(*)::BIGINT
                        FROM pharmacy_events
                        WHERE (%s::TEXT IS NULL OR counter_id = %s)
                          AND (%s::TEXT IS NULL OR department = %s)
                    ) AS pharmacy_filtered_total,
                    (
                        SELECT COUNT(*)::BIGINT FROM pharmacy_events
                    ) AS pharmacy_exact_total
                """,
                (dept, dept, counter, counter, dept, dept),
            )
            row = cur.fetchone()
    return {
        "clinic_filtered_total": int(row[0] or 0),
        "clinic_exact_total": int(row[1] or 0),
        "pharmacy_filtered_total": int(row[2] or 0),
        "pharmacy_exact_total": int(row[3] or 0),
    }
