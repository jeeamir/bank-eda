import time
from contextlib import contextmanager

import psycopg2
from psycopg2.extras import RealDictCursor

from .core.config import settings
from .core.logging import get_logger

log = get_logger()


def wait_for_db(retries: int = 30, delay: int = 2) -> None:
    for attempt in range(1, retries + 1):
        try:
            psycopg2.connect(settings.database_url).close()
            log.info("Database is ready")
            return
        except psycopg2.OperationalError:
            log.info("Waiting for database... (%s/%s)", attempt, retries)
            time.sleep(delay)
    raise RuntimeError("Database is not available")


@contextmanager
def get_conn():
    """One connection = one DB transaction: commit on success, rollback on error."""
    conn = psycopg2.connect(settings.database_url, cursor_factory=RealDictCursor)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


@contextmanager
def get_read_conn():
    """Read-only queries go to the replica; if it is unavailable, fall back to the primary."""
    url = settings.database_read_url or settings.database_url
    try:
        conn = psycopg2.connect(url, cursor_factory=RealDictCursor, connect_timeout=2)
    except psycopg2.OperationalError:
        log.warning("Read replica is unavailable, reading from the primary")
        conn = psycopg2.connect(settings.database_url, cursor_factory=RealDictCursor)
    try:
        yield conn
    finally:
        conn.rollback()
        conn.close()
