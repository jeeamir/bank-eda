"""partition transaction_status_history by month, add indexes

Revision ID: 0002_partitioning
Revises: 8b3f199ba846
"""
from typing import Sequence, Union

from alembic import op

# revision identifiers, used by Alembic.
revision: str = '0002_partitioning'
down_revision: Union[str, None] = '8b3f199ba846'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("""
-- 1. keep the old table (and the names of its sequence and index) out of the way
ALTER TABLE transaction_status_history RENAME TO transaction_status_history_old;
ALTER SEQUENCE transaction_status_history_id_seq RENAME TO transaction_status_history_old_id_seq;
ALTER INDEX idx_status_history_tx RENAME TO idx_status_history_tx_old;

-- 2. new parent table, partitioned by time (RANGE on changed_at).
--    The primary key of a partitioned table must contain the partition key.
CREATE TABLE transaction_status_history (
    id              BIGSERIAL,
    transaction_id  UUID        NOT NULL REFERENCES transactions (id),
    status          VARCHAR(30) NOT NULL,
    reason          TEXT,
    changed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (id, changed_at)
) PARTITION BY RANGE (changed_at);

-- 3. one partition per month + DEFAULT for rows outside the known ranges
CREATE TABLE transaction_status_history_2026_11 PARTITION OF transaction_status_history
    FOR VALUES FROM ('2026-11-01') TO ('2026-12-01');
CREATE TABLE transaction_status_history_2026_12 PARTITION OF transaction_status_history
    FOR VALUES FROM ('2026-12-01') TO ('2027-01-01');
CREATE TABLE transaction_status_history_2027_01 PARTITION OF transaction_status_history
    FOR VALUES FROM ('2027-01-01') TO ('2027-02-01');
CREATE TABLE transaction_status_history_2027_02 PARTITION OF transaction_status_history
    FOR VALUES FROM ('2027-02-01') TO ('2027-03-01');
CREATE TABLE transaction_status_history_2027_03 PARTITION OF transaction_status_history
    FOR VALUES FROM ('2027-03-01') TO ('2027-04-01');
CREATE TABLE transaction_status_history_default PARTITION OF transaction_status_history DEFAULT;

-- 4. move existing rows (Postgres routes each row to its partition) and drop the old table
INSERT INTO transaction_status_history (transaction_id, status, reason, changed_at)
SELECT transaction_id, status, reason, changed_at
FROM transaction_status_history_old
ORDER BY id;
DROP TABLE transaction_status_history_old;

-- 5. indexes for the real queries
-- index on the parent is created automatically in every partition
CREATE INDEX idx_status_history_tx ON transaction_status_history (transaction_id);
-- "latest transfers of an account": equality column first, then the sort column
CREATE INDEX idx_tx_from_created ON transactions (from_account, created_at DESC);
CREATE INDEX idx_tx_status ON transactions (status);
""")


def downgrade() -> None:
    # partitioning itself is not reverted; only the new indexes on transactions are dropped
    op.execute("DROP INDEX IF EXISTS idx_tx_from_created;")
    op.execute("DROP INDEX IF EXISTS idx_tx_status;")
