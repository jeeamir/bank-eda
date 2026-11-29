"""Event envelope shared by every event this service publishes."""
import json
import uuid
from datetime import datetime, timezone
from typing import Any

from ..core.config import settings
from ..domain.enums import EventType

EVENT_VERSION = 1


def build_event(event_type: EventType, data: dict[str, Any]) -> dict[str, Any]:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type.value,
        "event_version": EVENT_VERSION,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "producer": settings.service_name,
        "data": data,
    }


def serialize(event: dict[str, Any]) -> bytes:
    # default=str turns Decimal / UUID / datetime into strings
    return json.dumps(event, default=str).encode("utf-8")


def deserialize(raw: bytes) -> dict[str, Any]:
    return json.loads(raw)
