"""create fraud tables

Revision ID: 31fa19b5daf6
Revises: 
Create Date: 2026-12-02 19:11:54.035255

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '31fa19b5daf6'
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("""
    CREATE TABLE transaction_history (
        transaction_id  UUID PRIMARY KEY,
        from_account    VARCHAR(20)    NOT NULL,
        to_account      VARCHAR(20)    NOT NULL,
        amount          NUMERIC(14, 2) NOT NULL,
        created_at      TIMESTAMPTZ    NOT NULL
    );
    CREATE INDEX idx_history_sender_time ON transaction_history (from_account, created_at);

    CREATE TABLE fraud_checks (
        id              SERIAL PRIMARY KEY,
        transaction_id  UUID UNIQUE    NOT NULL,
        from_account    VARCHAR(20)    NOT NULL,
        to_account      VARCHAR(20)    NOT NULL,
        amount          NUMERIC(14, 2) NOT NULL,
        risk_score      INT            NOT NULL,
        decision        VARCHAR(10)    NOT NULL,
        reasons         JSONB          NOT NULL,
        checked_at      TIMESTAMPTZ    NOT NULL DEFAULT now()
    );

    CREATE TABLE blacklisted_accounts (
        account_id  VARCHAR(20) PRIMARY KEY,
        reason      TEXT        NOT NULL
    );
    INSERT INTO blacklisted_accounts (account_id, reason) VALUES
        ('ACC-6666', 'Money mule account reported by police'),
        ('ACC-9999', 'Phishing scam receiver');
    """)


def downgrade() -> None:
    op.execute("DROP TABLE blacklisted_accounts;")
    op.execute("DROP TABLE fraud_checks;")
    op.execute("DROP TABLE transaction_history;")