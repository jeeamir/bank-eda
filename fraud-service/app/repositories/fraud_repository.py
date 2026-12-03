import json
from datetime import datetime, timedelta
from decimal import Decimal

from ..domain.enums import Decision
from ..domain.rules import VELOCITY_WINDOW_SEC, SenderStats


SQL_IS_CHECKED = "SELECT 1 FROM fraud_checks WHERE transaction_id = %s"

SQL_IS_BLACKLISTED = "SELECT 1 FROM blacklisted_accounts WHERE account_id = %s"

SQL_SENDER_STATS = """
    SELECT count(*) FILTER (WHERE created_at >= %s)       AS recent,
           count(*)                                         AS total,
           coalesce(avg(amount), 0)                         AS avg_amount,
           coalesce(array_agg(DISTINCT to_account), '{}')   AS receivers
    FROM transaction_history
    WHERE from_account = %s
"""

SQL_ADD_HISTORY = """
    INSERT INTO transaction_history (transaction_id, from_account, to_account, amount, created_at)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT DO NOTHING
"""

SQL_SAVE_CHECK = """
    INSERT INTO fraud_checks
        (transaction_id, from_account, to_account, amount, risk_score, decision, reasons)
    VALUES (%s, %s, %s, %s, %s, %s, %s)
"""


def is_checked(cur, tx_id: str) -> bool:
    cur.execute(SQL_IS_CHECKED, (tx_id,))
    tx = cur.fetchone()
    if tx is not None:
        return True
    return False

def is_blacklisted(cur, account_id: str) -> bool:
    cur.execute(SQL_IS_BLACKLISTED, (account_id,))
    return cur.fetchone() is not None

def get_sender_stats(cur, sender: str, created_at: datetime) -> SenderStats:
    window_start = created_at - timedelta(seconds=VELOCITY_WINDOW_SEC)
    cur.execute(SQL_SENDER_STATS, (window_start, sender))
    row = cur.fetchone()
    return SenderStats(
        transfers_last_window=row["recent"],
        history_count=row["total"],
        average_amount=Decimal(row["avg_amount"]),
        known_receivers=set(row["receivers"])
    )

def add_to_history(cur, tx_id: str, from_account, to_account, amount: Decimal, created_at: datetime) -> None:
    cur.execute(SQL_ADD_HISTORY, (tx_id, from_account, to_account, amount, created_at))

def save_check(cur, tx_id: str, from_account, to_account, amount: Decimal, score: int, decision: Decision, reasons: list[dict]) -> None:
    json_reasons = json.dumps(reasons)
    cur.execute(SQL_SAVE_CHECK, (tx_id, from_account, to_account, amount, score, decision.value, json_reasons))