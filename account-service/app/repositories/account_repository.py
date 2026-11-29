"""All SQL of the Account Service (MySQL)."""
from decimal import Decimal
from typing import Any

from ..domain.enums import EntryType, FailureReason, TransferResult


def lock_accounts(cur, *account_ids: str) -> dict[str, dict[str, Any]]:
    """SELECT ... FOR UPDATE: row locks until commit, in a fixed order to avoid deadlocks."""
    placeholders = ", ".join(["%s"] * len(account_ids))
    cur.execute(
        f"SELECT account_id, balance FROM accounts "
        f"WHERE account_id IN ({placeholders}) ORDER BY account_id FOR UPDATE",
        account_ids,
    )
    return {row["account_id"]: row for row in cur.fetchall()}


def change_balance(cur, account_id: str, delta: Decimal) -> Decimal:
    cur.execute(
        "UPDATE accounts SET balance = balance + %s, updated_at = CURRENT_TIMESTAMP(6) "
        "WHERE account_id = %s",
        (delta, account_id),
    )
    # MySQL has no RETURNING, so the new balance is read separately
    cur.execute("SELECT balance FROM accounts WHERE account_id = %s", (account_id,))
    return cur.fetchone()["balance"]


def add_ledger_entry(cur, tx_id: str, account_id: str, entry_type: EntryType,
                     amount: Decimal, balance_after: Decimal) -> None:
    cur.execute(
        """
        INSERT INTO ledger_entries (transaction_id, account_id, entry_type, amount, balance_after)
        VALUES (%s, %s, %s, %s, %s)
        """,
        (tx_id, account_id, entry_type.value, amount, balance_after),
    )


def get_processed(cur, tx_id: str) -> dict[str, Any] | None:
    cur.execute("SELECT * FROM processed_transactions WHERE transaction_id = %s", (tx_id,))
    return cur.fetchone()


def save_processed(cur, tx_id: str, from_account: str, to_account: str, amount: Decimal,
                   result: TransferResult, reason: FailureReason | None,
                   from_balance_after: Decimal | None, to_balance_after: Decimal | None) -> None:
    cur.execute(
        """
        INSERT INTO processed_transactions
            (transaction_id, from_account, to_account, amount, result, reason,
             from_balance_after, to_balance_after)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (tx_id, from_account, to_account, amount, result.value,
         reason.value if reason else None, from_balance_after, to_balance_after),
    )


def list_accounts(cur) -> list[dict[str, Any]]:
    cur.execute("SELECT * FROM accounts ORDER BY account_id")
    return cur.fetchall()


def get_account(cur, account_id: str) -> dict[str, Any] | None:
    cur.execute("SELECT * FROM accounts WHERE account_id = %s", (account_id,))
    account = cur.fetchone()
    if account is None:
        return None
    cur.execute(
        """
        SELECT transaction_id, entry_type, amount, balance_after, created_at
        FROM ledger_entries WHERE account_id = %s ORDER BY id DESC LIMIT 20
        """,
        (account_id,),
    )
    account["ledger"] = cur.fetchall()
    return account
