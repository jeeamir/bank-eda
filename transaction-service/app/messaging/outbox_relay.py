"""Transactional Outbox relay.

create_transfer() does NOT talk to Kafka. It writes the transfer AND its event into the
`outbox` table in one database transaction (atomic: both or nothing).
This background thread reads unpublished rows, sends them to Kafka and marks them as published.

Guarantee: at-least-once. If the service crashes after Kafka confirmed the event but before
`published_at` was saved, the event is sent again -> consumers are idempotent, so this is safe.
"""
import threading

from ..core.logging import get_logger
from ..db import get_conn
from ..repositories import outbox_repository
from .producer import producer

log = get_logger()

POLL_INTERVAL_SEC = 0.5
BATCH_SIZE = 100


class OutboxRelay:
    def __init__(self):
        self._stop_event = threading.Event()

    def start(self) -> None:
        threading.Thread(target=self._loop, daemon=True, name="outbox-relay").start()
        log.info("Outbox relay started")

    def stop(self) -> None:
        self._stop_event.set()

    def _loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                sent = self.publish_batch()
            except Exception:
                log.exception("Outbox relay failed, will retry")
                sent = 0
            if sent == 0:
                # nothing to send (or Kafka is down): wait a bit before the next poll
                self._stop_event.wait(POLL_INTERVAL_SEC)

    def publish_batch(self) -> int:
        # one DB transaction per batch; FOR UPDATE SKIP LOCKED lets several instances
        # of the service run relays in parallel without sending the same row twice
        with get_conn() as conn, conn.cursor() as cur:
            rows = outbox_repository.fetch_unpublished(cur, BATCH_SIZE)
            for row in rows:
                # if Kafka is unavailable this raises -> transaction rolls back,
                # rows stay unpublished and are retried on the next poll
                producer.publish(row["topic"], key=row["event_key"], event=row["payload"])
                outbox_repository.mark_published(cur, row["event_id"])
        return len(rows)


relay = OutboxRelay()
