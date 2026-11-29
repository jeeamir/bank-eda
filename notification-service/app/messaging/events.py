"""This service only consumes events, so it only needs to decode them."""
import json
from typing import Any


def deserialize(raw: bytes) -> dict[str, Any]:
    return json.loads(raw)
