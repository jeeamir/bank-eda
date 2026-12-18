import threading

from confluent_kafka import Consumer

from ..core.config import settings
from ..core.logging import get_logger
from .events import deserialize

log = get_logger()


class EventConsumer:
    def __init__(self, topics: list[str], handler):
        self._topics = topics
        self._handler = handler
        self._stop_event = threading.Event()
        self._consumer = Consumer({
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": settings.consumer_group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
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
                try:
                    event = deserialize(msg.value())
                except ValueError:
                    log.error("Skipping malformed message at offset %s", msg.offset())
                    self._consumer.commit(message=msg, asynchronous=False)
                    continue

                log.info("Received %s from %s [partition=%s offset=%s]",
                         event.get("event_type"), msg.topic(), msg.partition(), msg.offset())
                try:
                    self._handler(event)
                except Exception:
                    log.exception("Failed to handle %s", event.get("event_type"))

                self._consumer.commit(message=msg, asynchronous=False)
        finally:
            self._consumer.close()
