import time
from contextlib import contextmanager

import pymysql
from pymysql.cursors import DictCursor
from sqlalchemy.engine import make_url

from .core.config import settings
from .core.logging import get_logger

log = get_logger()

# DATABASE_URL is shared with Alembic, so it is parsed here for PyMySQL
_url = make_url(settings.database_url)
_CONNECT_ARGS = {
    "host": _url.host,
    "port": _url.port or 3306,
    "user": _url.username,
    "password": _url.password,
    "database": _url.database,
    "charset": "utf8mb4",
    "autocommit": False,
}


def _connect(**extra):
    return pymysql.connect(**_CONNECT_ARGS, **extra)


def wait_for_db(retries: int = 30, delay: int = 2) -> None:
    for attempt in range(1, retries + 1):
        try:
            _connect().close()
            log.info("Database is ready")
            return
        except pymysql.err.OperationalError:
            log.info("Waiting for database... (%s/%s)", attempt, retries)
            time.sleep(delay)
    raise RuntimeError("Database is not available")


@contextmanager
def get_conn():
    """One connection = one DB transaction: commit on success, rollback on error."""
    conn = _connect(cursorclass=DictCursor)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
