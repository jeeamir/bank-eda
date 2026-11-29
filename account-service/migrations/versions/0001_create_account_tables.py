"""create account tables and seed demo accounts

Revision ID: 0001_account_tables
Revises:
Create Date: 2026-11-29

"""
from typing import Sequence, Union

from alembic import op

revision: str = "0001_account_tables"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


# PyMySQL runs one statement per execute, so every statement is a separate op.execute
def upgrade() -> None:
    op.execute("""
        CREATE TABLE accounts (
            account_id  VARCHAR(20)    NOT NULL PRIMARY KEY,
            owner_name  VARCHAR(100)   NOT NULL,
            balance     DECIMAL(14, 2) NOT NULL,
            currency    CHAR(3)        NOT NULL DEFAULT 'KZT',
            updated_at  DATETIME(6)    NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            CONSTRAINT chk_balance_non_negative CHECK (balance >= 0)
        ) ENGINE=InnoDB
    """)
    op.execute("""
        CREATE TABLE ledger_entries (
            id              BIGINT         NOT NULL AUTO_INCREMENT PRIMARY KEY,
            transaction_id  CHAR(36)       NOT NULL,
            account_id      VARCHAR(20)    NOT NULL,
            entry_type      VARCHAR(6)     NOT NULL,
            amount          DECIMAL(14, 2) NOT NULL,
            balance_after   DECIMAL(14, 2) NOT NULL,
            created_at      DATETIME(6)    NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            CONSTRAINT fk_ledger_account FOREIGN KEY (account_id) REFERENCES accounts (account_id),
            INDEX idx_ledger_account (account_id, id)
        ) ENGINE=InnoDB
    """)
    op.execute("""
        CREATE TABLE processed_transactions (
            transaction_id      CHAR(36)       NOT NULL PRIMARY KEY,
            from_account        VARCHAR(20)    NOT NULL,
            to_account          VARCHAR(20)    NOT NULL,
            amount              DECIMAL(14, 2) NOT NULL,
            result              VARCHAR(10)    NOT NULL,
            reason              VARCHAR(40),
            from_balance_after  DECIMAL(14, 2),
            to_balance_after    DECIMAL(14, 2),
            processed_at        DATETIME(6)    NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ) ENGINE=InnoDB
    """)
    op.execute("""
        INSERT INTO accounts (account_id, owner_name, balance) VALUES
            ('ACC-1001', 'Amir Nurlanov',   500000.00),
            ('ACC-1002', 'Dana Serikova',   250000.00),
            ('ACC-1003', 'Timur Akhmetov',   50000.00),
            ('ACC-1004', 'Aigerim Bekova', 3000000.00),
            ('ACC-6666', 'Unknown (mule)',        0.00)
    """)


def downgrade() -> None:
    op.execute("DROP TABLE processed_transactions")
    op.execute("DROP TABLE ledger_entries")
    op.execute("DROP TABLE accounts")
