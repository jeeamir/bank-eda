from uuid import UUID

from ..domain.enums import TransactionStatus
from ..schemas.transaction import TransferRequest


def create(cur, tx_id: UUID, req: TransferRequest) -> dict:
    cur.execute(
        """
        INSERT INTO transactions
        (id, from_account, to_account, amount, description, status) 
        VALUES (%s, %s, %s, %s, %s, %s)
        RETURNING *
        """,
        (str(tx_id), req.from_account, req.to_account, req.amount, req.description, TransactionStatus.PENDING.value),
    )

    return cur.fetchone()


def add_history(cur, tx_id: UUID, status: TransactionStatus, reason: str | None = None) -> None:
    cur.execute("""
        INSERT INTO transaction_status_history 
        (transaction_id, status, reason) 
        VALUES (%s, %s, %s)
        """,
        (str(tx_id), status.value, reason),
    )


def get_by_id(cur, tx_id: UUID):
    cur.execute("SELECT * FROM transactions WHERE id = %s", (str(tx_id),))

    tx = cur.fetchone()

    if tx is None:
        return None

    cur.execute("""
        SELECT status, reason, changed_at FROM transaction_status_history WHERE transaction_id = %s ORDER BY id
        """,
        (str(tx_id),),
    )
    tx["history"] = cur.fetchall()
    return tx


def update_status(cur, tx_id: UUID, status: TransactionStatus, reason: str | None = None, risk_score: int | None = None, failure_reason: str | None = None) -> bool:
    cur.execute("""
        UPDATE transactions SET status = %s, risk_score = COALESCE(%s, risk_score), failure_reason = COALESCE(%s, failure_reason), updated_at = now() WHERE id = %s AND status <> %s

    """,
        (status.value, risk_score, failure_reason, str(tx_id), status.value),
    )

    if cur.rowcount > 0:
        add_history(cur, tx_id, status, reason)
        return True
    return False

