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
                self._stop_event.wait(POLL_INTERVAL_SEC)

    def publish_batch(self) -> int:
        with get_conn() as conn, conn.cursor() as cur:
            rows = outbox_repository.fetch_unpublished(cur, BATCH_SIZE)
            for row in rows:
                producer.publish(row["topic"], key=row["event_key"], event=row["payload"])
                outbox_repository.mark_published(cur, row["event_id"])
        return len(rows)


relay = OutboxRelay()
