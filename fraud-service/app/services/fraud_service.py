from ..db import get_conn
from ..core.logging import get_logger
from datetime import datetime
from decimal import Decimal
from ..domain.enums import EventType, Decision
from ..domain.rules import evaluate, decide
from ..repositories import fraud_repository
from ..messaging.events import build_event
from ..messaging.producer import producer
from ..core.config import settings


log = get_logger()


def handle_event(event):
    etype = event["event_type"]
    if etype != EventType.TRANSACTION_CREATED.value:
        return

    data = event["data"]
    tx_id = data["transaction_id"]
    sender = data["from_account"]
    receiver = data["to_account"]
    amount = Decimal(data["amount"])
    created_at = datetime.fromisoformat(data["created_at"])

    with get_conn() as conn, conn.cursor() as cur:
        if fraud_repository.is_checked(cur, tx_id):
            log.info("Transaction %s is already checked", tx_id)
            return

        sender_stats = fraud_repository.get_sender_stats(cur, sender, created_at)
        blacklisted = fraud_repository.is_blacklisted(cur, receiver)

        score, reasons = evaluate(amount, receiver, created_at, sender_stats, blacklisted)
        decision = decide(score)

        fraud_repository.save_check(cur, tx_id, sender, receiver, amount, score, decision, reasons)
        fraud_repository.add_to_history(cur, tx_id, sender, receiver, amount, created_at)

    event_type = EventType.TRANSACTION_APPROVED if decision == Decision.APPROVED else EventType.FRAUD_DETECTED

    result = {**data, "risk_score": score, "reasons": reasons}
    out_event = build_event(event_type, result)

    producer.publish(settings.topic_fraud_results, key=sender, event=out_event)

    log.info("Transaction %s: score=%s rules=%s -> %s",
             tx_id, score, [r["rule"] for r in reasons], decision.value)










