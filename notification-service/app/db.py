import time

from pymongo import ASCENDING, DESCENDING, MongoClient
from pymongo.collection import Collection
from pymongo.errors import PyMongoError

from .core.config import settings
from .core.logging import get_logger

log = get_logger()

client = MongoClient(settings.mongo_url, serverSelectionTimeoutMS=3000, tz_aware=True)
db = client[settings.mongo_db_name]


def notifications() -> Collection:
    return db["notifications"]


def wait_for_db(retries: int = 30, delay: int = 2) -> None:
    for attempt in range(1, retries + 1):
        try:
            client.admin.command("ping")
            log.info("Database is ready")
            return
        except PyMongoError:
            log.info("Waiting for database... (%s/%s)", attempt, retries)
            time.sleep(delay)
    raise RuntimeError("Database is not available")


def init_indexes() -> None:
    """MongoDB has no schema/migrations: indexes are created on startup (idempotent)."""
    # one notification per (event, account) -> a re-delivered event is not stored twice
    notifications().create_index([("event_id", ASCENDING), ("account_id", ASCENDING)],
                                 unique=True, name="uniq_event_account")
    notifications().create_index([("account_id", ASCENDING), ("created_at", DESCENDING)],
                                 name="by_account_newest")
