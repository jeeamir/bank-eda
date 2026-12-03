from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from .enums import Decision

BLOCK_THRESHOLD = 70
LARGE_AMOUNT = Decimal("1000000")
NEW_RECEIVER_AMOUNT = Decimal("200000")
VELOCITY_WINDOW_SEC = 60
VELOCITY_MAX = 3
UNUSUAL_MULTIPLIER = 5
LOCAL_TZ = ZoneInfo("Asia/Almaty")




@dataclass
class SenderStats:
    transfers_last_window: int = 0
    history_count: int = 0
    average_amount: Decimal = Decimal("0")
    known_receivers: set[str] = field(default_factory=set)

def evaluate(amount: Decimal, to_account: str, created_at: datetime, stats: SenderStats, blacklisted: bool) -> tuple[int, list[dict]]:
    reasons = []
    local_hour = created_at.astimezone(LOCAL_TZ).hour

    if amount >= LARGE_AMOUNT:
        reasons.append({
            "rule": "LARGE_AMOUNT",
            "points": 40,
            "detail": f"amount {amount} >= {LARGE_AMOUNT}",
        })

    if blacklisted:
        reasons.append({
            "rule": "BLACKLISTED_RECEIVER",
            "points": 100,
            "detail": f"{to_account} is a known fraud account",
        })


    if stats.transfers_last_window >= VELOCITY_MAX:
        reasons.append({
            "rule": "HIGH_VELOCITY",
            "points": 40,
            "detail": f"{stats.transfers_last_window} transfers in the last {VELOCITY_WINDOW_SEC}s"
        })

    if stats.history_count >= 3 and amount > stats.average_amount * UNUSUAL_MULTIPLIER:
        reasons.append({
            "rule": "UNUSUAL_AMOUNT",
            "points": 30,
            "detail": f"amount is more than {UNUSUAL_MULTIPLIER}x the average ({stats.average_amount:.0f})"
        })

    if to_account not in stats.known_receivers and amount >= NEW_RECEIVER_AMOUNT:
        reasons.append({
            "rule": "NEW_RECEIVER_BIG_AMOUNT",
            "points": 15,
            "detail": f"first transfer to {to_account} with amount >= {NEW_RECEIVER_AMOUNT}"
        })

    if 0 <= local_hour < 5:
        reasons.append({
            "rule": "NIGHT_TIME",
            "points": 15,
            "detail": f"transfer at {local_hour:02d}:xx local time"
        })

    score = min(sum(r["points"] for r in reasons), 100)
    return score, reasons

def decide(score: int) -> Decision:
    return Decision.REJECTED if score >= BLOCK_THRESHOLD else Decision.APPROVED

