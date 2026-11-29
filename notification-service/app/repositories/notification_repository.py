"""All MongoDB access of the Notification Service."""
from typing import Any

from pymongo import DESCENDING
from pymongo.errors import DuplicateKeyError

from ..db import notifications


def insert(doc: dict[str, Any]) -> bool:
    """Returns False if this (event_id, account_id) pair was already stored."""
    try:
        notifications().insert_one(doc)
        return True
    except DuplicateKeyError:
        return False


def find(account_id: str | None, limit: int) -> list[dict[str, Any]]:
    query = {"account_id": account_id} if account_id else {}
    cursor = notifications().find(query, {"_id": 0}).sort("created_at", DESCENDING).limit(limit)
    return list(cursor)
