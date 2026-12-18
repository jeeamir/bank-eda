"""transactional outbox table

Revision ID: 0003_outbox
Revises: 0002_partitioning
"""
from typing import Sequence, Union

from alembic import op

revision: str = '0003_outbox'
down_revision: Union[str, None] = '0002_partitioning'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("""
-- events are written here in the SAME database transaction as the business change;
-- the outbox relay publishes them to Kafka afterwards
CREATE TABLE outbox (
    event_id      UUID PRIMARY KEY,
    topic         VARCHAR(100) NOT NULL,
    event_key     VARCHAR(100) NOT NULL,
    payload       JSONB        NOT NULL,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ
);

-- partial index: the relay only looks for unpublished rows, so only they are indexed
CREATE INDEX idx_outbox_unpublished ON outbox (created_at) WHERE published_at IS NULL;
""")


def downgrade() -> None:
    op.execute("DROP TABLE outbox;")
