import uuid

from ..core.config import settings
from ..core.logging import get_logger
from ..db import get_conn, get_read_conn
from ..domain.enums import EventType, TransactionStatus
from ..messaging.events import build_event
from ..repositories import outbox_repository, transaction_repository
from ..schemas.transaction import TransferRequest

log = get_logger()


class SameAccountError(Exception):
    """Sender and receiver are the same account."""


def create_transfer(req: TransferRequest) -> dict:
    if req.from_account == req.to_account:
        raise SameAccountError("Sender and receiver must be different accounts")

    tx_id = uuid.uuid4()

    with get_conn() as conn, conn.cursor() as cur:
        row = transaction_repository.create(cur, tx_id, req)
        transaction_repository.add_history(cur, tx_id, TransactionStatus.PENDING, "created")

        event = build_event(EventType.TRANSACTION_CREATED, {
            "transaction_id": str(tx_id),
            "from_account": req.from_account,
            "to_account": req.to_account,
            "amount": str(req.amount),
            "currency": row["currency"],
            "created_at": row["created_at"].isoformat(),
        })
        # Transactional Outbox: the event is saved in the SAME DB transaction as the transfer.
        # Either both are committed or neither. OutboxRelay publishes it to Kafka afterwards.
        outbox_repository.add(cur, settings.topic_transactions, key=req.from_account, event=event)

    log.info("Transaction %s created: %s -> %s, amount=%s",
             tx_id, req.from_account, req.to_account, req.amount)
    return row


def get_transfer(tx_id: uuid.UUID) -> dict | None:
    # reads are served by the read replica (streaming replication from the primary)
    with get_read_conn() as conn, conn.cursor() as cur:
        return transaction_repository.get_by_id(cur, tx_id)


def handle_event(event: dict) -> None:
    """Called by the Kafka consumer for every event from fraud-results / account-events."""
    etype = event["event_type"]
    data = event["data"]
    tx_id = uuid.UUID(data["transaction_id"])

    with get_conn() as conn, conn.cursor() as cur:
        if etype == EventType.TRANSACTION_APPROVED.value:
            changed = transaction_repository.update_status(
                cur, tx_id, TransactionStatus.FRAUD_CHECK_PASSED,
                reason=f"risk score {data['risk_score']}",
                risk_score=data["risk_score"],
            )
        elif etype == EventType.FRAUD_DETECTED.value:
            changed = transaction_repository.update_status(
                cur, tx_id, TransactionStatus.REJECTED_FRAUD,
                reason=f"blocked, risk score {data['risk_score']}",
                risk_score=data["risk_score"],
            )
        elif etype == EventType.TRANSFER_COMPLETED.value:
            changed = transaction_repository.update_status(
                cur, tx_id, TransactionStatus.COMPLETED,
                reason="money moved",
            )
        elif etype == EventType.TRANSFER_FAILED.value:
            changed = transaction_repository.update_status(
                cur, tx_id, TransactionStatus.FAILED,
                reason=data["reason"],
                failure_reason=data["reason"],
            )
        else:
            return

    if changed:
        log.info("Transaction %s updated by %s", tx_id, etype)
    else:
        log.info("Transaction %s: %s already applied, skipped", tx_id, etype)