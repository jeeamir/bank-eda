from confluent_kafka import KafkaException, Producer

from ..core.config import settings
from ..core.logging import get_logger
from .events import serialize

log = get_logger()


class EventProducer:
    def __init__(self):
        self._producer = Producer({
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "client.id": settings.service_name,
            # the write is confirmed only when all in-sync replicas (>= min.insync.replicas=2) have it
            "acks": "all",
            # broker drops duplicates caused by producer retries
            "enable.idempotence": True,
        })

    def publish(self, topic: str, key: str, event: dict) -> None:
        """Send one event and wait for the broker's confirmation.
        Raises if Kafka did not confirm it, so the caller (outbox relay) can retry later."""
        errors = []

        def on_delivery(err, msg):
            if err is not None:
                errors.append(err)

        self._producer.produce(topic=topic, key=key.encode(), value=serialize(event), on_delivery=on_delivery)
        remaining = self._producer.flush(10)
        if errors or remaining:
            raise KafkaException(errors[0] if errors else "delivery timed out")
        log.info("Published %s to %s (key=%s)", event["event_type"], topic, key)

    def close(self) -> None:
        self._producer.flush(10)


producer = EventProducer()
