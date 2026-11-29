"""create transactions tables

Revision ID: 8b3f199ba846
Revises: 
Create Date: 2026-11-29 17:49:31.674621

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '8b3f199ba846'
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute( """
CREATE TABLE transactions (
    id              UUID PRIMARY KEY,
    from_account    VARCHAR(20)    NOT NULL,
    to_account      VARCHAR(20)    NOT NULL,
    amount          NUMERIC(14, 2) NOT NULL CHECK (amount > 0),
    currency        VARCHAR(3)     NOT NULL DEFAULT 'KZT',
    description     TEXT,
    status          VARCHAR(30)    NOT NULL,
    risk_score      INT,
    failure_reason  TEXT,
    created_at      TIMESTAMPTZ    NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ    NOT NULL DEFAULT now()
);

CREATE TABLE transaction_status_history (
    id              SERIAL PRIMARY KEY,
    transaction_id  UUID        NOT NULL REFERENCES transactions(id),
    status          VARCHAR(30) NOT NULL,
    reason          TEXT,
    changed_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
    
CREATE INDEX idx_status_history_tx ON transaction_status_history (transaction_id);
""")




def downgrade() -> None:
    op.execute("DROP TABLE transaction_status_history;")
    op.execute("DROP TABLE transactions;")
