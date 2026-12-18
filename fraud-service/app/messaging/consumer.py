import threading
import time

from confluent_kafka import Consumer, Producer

from ..core.config import settings
from ..core.logging import get_logger
from .events import deserialize

log = get_logger()

# retry policy for a failing handler: 3 more attempts with exponential backoff 0.5s -> 1s -> 2s
MAX_RETRIES = 3
BACKOFF_BASE_SEC = 0.5
DLQ_SUFFIX = ".dlq"


class EventConsumer:
    def __init__(self, topics: list[str], handler):
        self._topics = topics
        self._handler = handler
        self._stop_event = threading.Event()
        self._consumer = Consumer({
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": settings.consumer_group,
            "auto.offset.reset": "earliest",
            # offset is committed by hand AFTER processing -> at-least-once delivery
            "enable.auto.commit": False,
        })
        # used only to move "poison" messages to the dead-letter topic
        self._dlq_producer = Producer({
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,
        })

    def start(self) -> None:
        threading.Thread(target=self._loop, daemon=True).start()

    def stop(self) -> None:
        self._stop_event.set()

    @staticmethod
    def _on_assign(consumer, partitions) -> None:
        log.info("Partitions assigned: %s", [f"{p.topic}[{p.partition}]" for p in partitions])

    @staticmethod
    def _on_revoke(consumer, partitions) -> None:
        log.info("Partitions revoked: %s", [f"{p.topic}[{p.partition}]" for p in partitions])

    def _loop(self) -> None:
        self._consumer.subscribe(self._topics, on_assign=self._on_assign, on_revoke=self._on_revoke)
        log.info("Subscribed to %s as group '%s'", self._topics, settings.consumer_group)
        try:
            while not self._stop_event.is_set():
                msg = self._consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    log.warning("Kafka error: %s", msg.error())
                    continue

                self._process(msg)
                # commit only after the message was handled or parked in the DLQ
                self._consumer.commit(message=msg, asynchronous=False)
        finally:
            self._consumer.close()
            self._dlq_producer.flush(10)

    def _process(self, msg) -> None:
        try:
            event = deserialize(msg.value())
        except Exception as exc:
            # cannot be parsed -> retrying will never help, send straight to the DLQ
            log.error("Malformed message at %s[%s]@%s", msg.topic(), msg.partition(), msg.offset())
            self._send_to_dlq(msg, f"deserialization error: {exc}", attempts=0)
            return

        log.info("Received %s from %s [partition=%s offset=%s]",
                 event.get("event_type"), msg.topic(), msg.partition(), msg.offset())

        for attempt in range(1, MAX_RETRIES + 2):
            try:
                self._handler(event)
                return
            except Exception as exc:
                if attempt > MAX_RETRIES:
                    log.exception("Giving up on %s after %s attempts", event.get("event_type"), attempt)
                    self._send_to_dlq(msg, repr(exc), attempts=attempt)
                    return
                delay = BACKOFF_BASE_SEC * 2 ** (attempt - 1)
                log.warning("Handler failed for %s (attempt %s/%s): %r. Retrying in %.1fs",
                            event.get("event_type"), attempt, MAX_RETRIES + 1, exc, delay)
                time.sleep(delay)

    def _send_to_dlq(self, msg, error: str, attempts: int) -> None:
        """Park the original message in <topic>.dlq with the reason in headers,
        so the partition is not blocked and the message can be inspected/replayed later."""
        dlq_topic = msg.topic() + DLQ_SUFFIX
        headers = [
            ("error", error[:500].encode()),
            ("attempts", str(attempts).encode()),
            ("original_topic", msg.topic().encode()),
            ("original_partition", str(msg.partition()).encode()),
            ("original_offset", str(msg.offset()).encode()),
            ("failed_by", settings.consumer_group.encode()),
        ]
        self._dlq_producer.produce(dlq_topic, key=msg.key(), value=msg.value(), headers=headers)
        self._dlq_producer.flush(10)
        log.error("Message %s[%s]@%s moved to %s", msg.topic(), msg.partition(), msg.offset(), dlq_topic)
