"""Turns business events into customer notifications."""
from datetime import datetime, timezone
from decimal import Decimal

from ..core.logging import get_logger
from ..domain.enums import EventType, NotificationType
from ..repositories import notification_repository

log = get_logger()


def _money(amount) -> str:
    return f"{Decimal(str(amount)):,.2f} KZT".replace(",", " ")


def build_messages(event: dict) -> list[tuple[str, NotificationType, str]]:
    """Returns (account_id, type, text) for every customer that must be notified."""
    etype, d = event["event_type"], event["data"]

    if etype == EventType.FRAUD_DETECTED.value:
        rules = ", ".join(r.get("rule", "?") for r in d.get("reasons", [])) or "suspicious activity"
        return [(d["from_account"], NotificationType.SECURITY_ALERT,
                 f"Transfer of {_money(d['amount'])} to {d['to_account']} was BLOCKED "
                 f"(risk score {d.get('risk_score')}: {rules}). If it was you, contact the bank.")]

    if etype == EventType.TRANSFER_COMPLETED.value:
        return [
            (d["from_account"], NotificationType.DEBIT,
             f"You sent {_money(d['amount'])} to {d['to_account']}. "
             f"Balance: {_money(d['from_balance_after'])}"),
            (d["to_account"], NotificationType.CREDIT,
             f"You received {_money(d['amount'])} from {d['from_account']}. "
             f"Balance: {_money(d['to_balance_after'])}"),
        ]

    if etype == EventType.TRANSFER_FAILED.value:
        return [(d["from_account"], NotificationType.TRANSFER_FAILED,
                 f"Transfer of {_money(d['amount'])} to {d['to_account']} failed: {d['reason']}")]

    return []  # e.g. TransactionApproved: nothing to tell the customer yet


def handle_event(event: dict) -> None:
    """Called by the Kafka consumer for every event from fraud-results / account-events."""
    for account_id, ntype, text in build_messages(event):
        stored = notification_repository.insert({
            "event_id": event["event_id"],
            "event_type": event["event_type"],
            "transaction_id": event["data"]["transaction_id"],
            "account_id": account_id,
            "type": ntype.value,
            "channel": "PUSH",
            "message": text,
            "read": False,
            "created_at": datetime.now(timezone.utc),
        })
        if stored:
            log.info("Notification for %s [%s]: %s", account_id, ntype.value, text)
        else:
            log.info("Duplicate event %s for %s skipped", event["event_id"], account_id)


def list_notifications(account_id: str | None, limit: int) -> list[dict]:
    return notification_repository.find(account_id, limit)
