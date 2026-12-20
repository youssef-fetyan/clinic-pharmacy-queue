"""PostgreSQL connection pooling, retried transactions, idempotent alert helpers, and sweeper."""

from __future__ import annotations

import logging
import threading
import time
from contextlib import contextmanager
from typing import Callable, Iterator, Optional, Sequence, TypeVar

import psycopg2
from psycopg2 import pool as pg_pool
from psycopg2.extensions import connection as PgConnection
from psycopg2.extensions import cursor as PgCursor

from common.config import AppConfig

logger = logging.getLogger(__name__)

T = TypeVar("T")

# Transient PostgreSQL SQLSTATE codes safe to retry for idempotent transactions
_TRANSIENT_PGCODES = frozenset(
    {
        "08000",  # connection_exception
        "08003",  # connection_does_not_exist
        "08006",  # connection_failure
        "40001",  # serialization_failure
        "40P01",  # deadlock_detected
        "55P03",  # lock_not_available / lock_timeout
        "57P01",  # admin_shutdown
        "57P02",  # crash_shutdown
        "57P03",  # cannot_connect_now
    }
)

_POOL_LOCK = threading.Lock()
_POOL: Optional[pg_pool.ThreadedConnectionPool] = None
_POOL_KEY: Optional[tuple[object, ...]] = None


def _pool_config_key(config: AppConfig) -> tuple[object, ...]:
    return (config.pg_host, config.pg_port, config.pg_database, config.pg_user, config.pg_password)


def _is_transient_pg_error(exc: BaseException) -> bool:
    """Return True if the PostgreSQL exception is transient and safe to retry."""
    if isinstance(exc, (psycopg2.OperationalError, psycopg2.InterfaceError, pg_pool.PoolError)):
        return True
    if isinstance(exc, psycopg2.Error):
        pgcode = getattr(exc, "pgcode", None)
        if pgcode in _TRANSIENT_PGCODES:
            return True
    return False


def _is_connection_broken(exc: BaseException) -> bool:
    """Return True if the underlying TCP/PostgreSQL connection should be evicted."""
    if isinstance(exc, (psycopg2.OperationalError, psycopg2.InterfaceError)):
        return True
    pgcode = getattr(exc, "pgcode", None)
    if isinstance(pgcode, str) and (pgcode.startswith("08") or pgcode.startswith("57P")):
        return True
    return False


def init_pool(
    config: AppConfig, minconn: int = 1, maxconn: int = 6
) -> pg_pool.ThreadedConnectionPool:
    """Initialize (or return the active) thread-safe PostgreSQL connection pool."""
    global _POOL, _POOL_KEY
    key = _pool_config_key(config)
    with _POOL_LOCK:
        if _POOL is not None and not _POOL.closed and _POOL_KEY == key:
            return _POOL
        if _POOL is not None and not _POOL.closed:
            try:
                _POOL.closeall()
            except Exception:
                logger.warning("Error closing stale PostgreSQL connection pool", exc_info=True)
        _POOL = pg_pool.ThreadedConnectionPool(
            minconn=minconn,
            maxconn=maxconn,
            **config.pg_connect_kwargs(),
        )
        _POOL_KEY = key
        logger.info(
            "Initialized PostgreSQL ThreadedConnectionPool (min=%d, max=%d) for %s:%s/%s",
            minconn,
            maxconn,
            config.pg_host,
            config.pg_port,
            config.pg_database,
        )
        return _POOL


def close_pool() -> None:
    """Close all pooled PostgreSQL connections cleanly during job shutdown."""
    global _POOL, _POOL_KEY
    with _POOL_LOCK:
        pool = _POOL
        _POOL = None
        _POOL_KEY = None
    if pool is not None and not pool.closed:
        try:
            pool.closeall()
            logger.info("Closed PostgreSQL ThreadedConnectionPool")
        except Exception:
            logger.warning("Error while closing PostgreSQL connection pool", exc_info=True)


def wait_for_postgres(
    config: AppConfig, max_attempts: int = 15, delay_seconds: float = 2.0
) -> None:
    """Wait until PostgreSQL accepts connections before starting a streaming query."""
    last_err: Optional[Exception] = None
    for attempt in range(1, max_attempts + 1):
        try:
            conn = psycopg2.connect(**config.pg_connect_kwargs())
            conn.close()
            logger.info(
                "Connected to PostgreSQL at %s:%s/%s",
                config.pg_host,
                config.pg_port,
                config.pg_database,
            )
            return
        except Exception as exc:
            last_err = exc
            logger.warning(
                "PostgreSQL not ready (attempt %d/%d): %s", attempt, max_attempts, exc
            )
            time.sleep(delay_seconds)
    raise RuntimeError(f"Could not connect to PostgreSQL after {max_attempts} attempts: {last_err}")


@contextmanager
def pg_transaction(
    config: AppConfig,
    max_connect_attempts: int = 3,
    base_delay: float = 0.25,
) -> Iterator[tuple[PgConnection, PgCursor]]:
    """Borrow a pooled UTC-configured PostgreSQL connection and commit or roll back cleanly.

    Retries transient connection acquisition/liveness failures with exponential backoff
    and evicts broken connections from the pool automatically.
    """
    pool: Optional[pg_pool.ThreadedConnectionPool] = None
    conn: Optional[PgConnection] = None

    for attempt in range(1, max_connect_attempts + 1):
        try:
            pool = init_pool(config)
            conn = pool.getconn()
            if conn.closed:
                pool.putconn(conn, close=True)
                conn = None
                raise psycopg2.OperationalError("Borrowed closed connection from pool")
            with conn.cursor() as setup_cur:
                setup_cur.execute("SET TIME ZONE 'UTC'")
            break
        except Exception as exc:
            if pool is not None and conn is not None:
                try:
                    pool.putconn(conn, close=True)
                except Exception:
                    pass
                conn = None
            if not _is_transient_pg_error(exc) or attempt >= max_connect_attempts:
                raise
            delay = base_delay * (2 ** (attempt - 1))
            logger.warning(
                "Transient PostgreSQL pool/connect error (attempt %d/%d), retrying in %.2fs: %s",
                attempt,
                max_connect_attempts,
                delay,
                exc,
            )
            time.sleep(delay)

    assert pool is not None and conn is not None
    discard_conn = False
    try:
        with conn.cursor() as cur:
            yield conn, cur
        conn.commit()
    except Exception as exc:
        discard_conn = _is_connection_broken(exc) or bool(conn.closed)
        if not conn.closed:
            try:
                conn.rollback()
            except Exception:
                discard_conn = True
        raise
    finally:
        try:
            pool.putconn(conn, close=discard_conn or bool(conn.closed))
        except Exception:
            logger.warning("Failed to return connection to PostgreSQL pool", exc_info=True)


def execute_in_transaction(
    config: AppConfig,
    work_fn: Callable[[PgConnection, PgCursor], T],
    *,
    max_attempts: int = 3,
    base_delay: float = 0.3,
) -> T:
    """Execute an idempotent transaction callback with bounded exponential-backoff retries."""
    for attempt in range(1, max_attempts + 1):
        try:
            with pg_transaction(config) as (conn, cur):
                return work_fn(conn, cur)
        except Exception as exc:
            if not _is_transient_pg_error(exc) or attempt >= max_attempts:
                raise
            delay = base_delay * (2 ** (attempt - 1))
            logger.warning(
                "Transient PostgreSQL transaction error (attempt %d/%d), retrying in %.2fs: %s",
                attempt,
                max_attempts,
                delay,
                exc,
            )
            time.sleep(delay)
    raise RuntimeError("execute_in_transaction exhausted retries unexpectedly")


def upsert_active_alert(
    cur: PgCursor,
    *,
    alert_key: str,
    source_domain: str,
    alert_type: str,
    severity: str,
    entity_id: str,
    department: Optional[str],
    threshold_value: float,
    actual_value: float,
    message: str,
) -> None:
    """Idempotently trigger or refresh an active operational alert.

    Preserves the original `triggered_at` while the alert remains active,
    and resets `triggered_at` if a previously resolved alert re-triggers.
    """
    cur.execute(
        """
        INSERT INTO operational_alerts (
            alert_key,
            source_domain,
            alert_type,
            severity,
            entity_id,
            department,
            threshold_value,
            actual_value,
            message,
            triggered_at,
            resolved_at,
            is_active,
            updated_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW(), NULL, TRUE, NOW())
        ON CONFLICT (alert_key) DO UPDATE SET
            severity        = EXCLUDED.severity,
            entity_id       = EXCLUDED.entity_id,
            department      = EXCLUDED.department,
            threshold_value = EXCLUDED.threshold_value,
            actual_value    = EXCLUDED.actual_value,
            message         = EXCLUDED.message,
            triggered_at    = CASE
                                WHEN operational_alerts.is_active
                                THEN operational_alerts.triggered_at
                                ELSE NOW()
                              END,
            resolved_at     = NULL,
            is_active       = TRUE,
            updated_at      = NOW()
        """,
        (
            alert_key,
            source_domain,
            alert_type,
            severity,
            entity_id,
            department,
            float(threshold_value),
            float(actual_value),
            message,
        ),
    )


def resolve_stale_alerts(
    cur: PgCursor,
    *,
    source_domain: str,
    alert_type: str,
    active_alert_keys: Sequence[str],
) -> int:
    """Auto-resolve active alerts of a given (domain, type) no longer breaching."""
    if active_alert_keys:
        cur.execute(
            """
            UPDATE operational_alerts
               SET is_active   = FALSE,
                   resolved_at = NOW(),
                   updated_at  = NOW()
             WHERE source_domain = %s
               AND alert_type    = %s
               AND is_active     = TRUE
               AND NOT (alert_key = ANY(%s))
            """,
            (source_domain, alert_type, list(active_alert_keys)),
        )
    else:
        cur.execute(
            """
            UPDATE operational_alerts
               SET is_active   = FALSE,
                   resolved_at = NOW(),
                   updated_at  = NOW()
             WHERE source_domain = %s
               AND alert_type    = %s
               AND is_active     = TRUE
            """,
            (source_domain, alert_type),
        )
    return cur.rowcount


class BackgroundAlertSweeper:
    """Lightweight daemon thread that periodically evaluates still-waiting alerts.

    Ensures alerts trigger and refresh elapsed durations even during quiet
    intervals when no new Kafka messages invoke Spark `foreachBatch`.
    """

    def __init__(
        self,
        name: str,
        interval_seconds: float,
        sweep_fn: Callable[[], None],
    ) -> None:
        self._name = name
        self._interval = max(1.0, float(interval_seconds))
        self._sweep_fn = sweep_fn
        self._stop_event = threading.Event()
        self._thread = threading.Thread(
            target=self._run, name=f"alert-sweeper-{name}", daemon=True
        )

    def start(self) -> None:
        logger.info(
            "Starting background alert sweeper '%s' (interval=%.1fs)",
            self._name,
            self._interval,
        )
        self._thread.start()

    def stop(self, timeout: float = 3.0) -> None:
        self._stop_event.set()
        if self._thread.is_alive():
            self._thread.join(timeout=timeout)
        logger.info("Stopped background alert sweeper '%s'", self._name)

    def _run(self) -> None:
        while not self._stop_event.wait(self._interval):
            try:
                self._sweep_fn()
            except Exception:
                logger.exception("Error during background alert sweep '%s'", self._name)
