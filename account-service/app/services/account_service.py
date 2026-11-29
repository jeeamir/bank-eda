"""Business logic: move money for approved transfers."""
from decimal import Decimal

from ..core.config import settings
from ..core.logging import get_logger
from ..db import get_conn
from ..domain.enums import EntryType, EventType, FailureReason, TransferResult
from ..messaging.events import build_event
from ..messaging.producer import producer
from ..repositories import account_repository

log = get_logger()


def _transfer(cur, tx_id: str, sender: str, receiver: str, amount: Decimal) -> dict:
    """Debit sender and credit receiver inside the caller's DB transaction."""
    accounts = account_repository.lock_accounts(cur, sender, receiver)

    if sender not in accounts:
        return {"result": TransferResult.FAILED, "reason": FailureReason.SENDER_ACCOUNT_NOT_FOUND}
    if receiver not in accounts:
        return {"result": TransferResult.FAILED, "reason": FailureReason.RECEIVER_ACCOUNT_NOT_FOUND}
    if accounts[sender]["balance"] < amount:
        return {"result": TransferResult.FAILED, "reason": FailureReason.INSUFFICIENT_FUNDS}

    from_balance = account_repository.change_balance(cur, sender, -amount)
    account_repository.add_ledger_entry(cur, tx_id, sender, EntryType.DEBIT, amount, from_balance)

    to_balance = account_repository.change_balance(cur, receiver, amount)
    account_repository.add_ledger_entry(cur, tx_id, receiver, EntryType.CREDIT, amount, to_balance)

    return {"result": TransferResult.COMPLETED, "reason": None,
            "from_balance_after": from_balance, "to_balance_after": to_balance}


def handle_event(event: dict) -> None:
    """Called by the Kafka consumer for every event from fraud-results."""
    if event["event_type"] != EventType.TRANSACTION_APPROVED.value:
        return  # FraudDetected -> money never moves, nothing to do

    data = event["data"]
    tx_id = data["transaction_id"]
    sender, receiver = data["from_account"], data["to_account"]
    amount = Decimal(data["amount"])

    with get_conn() as conn, conn.cursor() as cur:
        processed = account_repository.get_processed(cur, tx_id)
        if processed:
            # duplicate delivery: do NOT move money again, just re-publish the stored result
            log.info("Transaction %s already processed (%s), re-publishing result",
                     tx_id, processed["result"])
            outcome = {
                "result": TransferResult(processed["result"]),
                "reason": FailureReason(processed["reason"]) if processed["reason"] else None,
                "from_balance_after": processed["from_balance_after"],
                "to_balance_after": processed["to_balance_after"],
            }
        else:
            outcome = _transfer(cur, tx_id, sender, receiver, amount)
            account_repository.save_processed(
                cur, tx_id, sender, receiver, amount, outcome["result"], outcome["reason"],
                outcome.get("from_balance_after"), outcome.get("to_balance_after"),
            )
            log.info("Transfer %s: %s -> %s amount=%s : %s %s", tx_id, sender, receiver, amount,
                     outcome["result"].value, outcome["reason"].value if outcome["reason"] else "")

    # publish only after the DB commit succeeded
    payload = {
        "transaction_id": tx_id,
        "from_account": sender,
        "to_account": receiver,
        "amount": str(amount),
        "currency": data.get("currency", "KZT"),
    }
    if outcome["result"] is TransferResult.COMPLETED:
        payload["from_balance_after"] = str(outcome["from_balance_after"])
        payload["to_balance_after"] = str(outcome["to_balance_after"])
        event_out = build_event(EventType.TRANSFER_COMPLETED, payload)
    else:
        payload["reason"] = outcome["reason"].value
        event_out = build_event(EventType.TRANSFER_FAILED, payload)

    producer.publish(settings.topic_account_events, key=sender, event=event_out)


def list_accounts() -> list[dict]:
    with get_conn() as conn, conn.cursor() as cur:
        return account_repository.list_accounts(cur)


def get_account(account_id: str) -> dict | None:
    with get_conn() as conn, conn.cursor() as cur:
        return account_repository.get_account(cur, account_id)
