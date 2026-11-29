from confluent_kafka import Producer

from ..core.config import settings
from ..core.logging import get_logger
from .events import serialize

log = get_logger()


class EventProducer:
    def __init__(self):
        self._producer = Producer({
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "client.id": settings.service_name,
            "acks": "all",
            "enable.idempotence": True,
        })

    def publish(self, topic: str, key: str, event: dict) -> None:
        self._producer.produce(topic=topic, key=key.encode(), value=serialize(event),
                               on_delivery=self._on_delivery)
        self._producer.flush(10)
        log.info("Published %s to %s (key=%s)", event["event_type"], topic, key)

    def _on_delivery(self, err, msg):
        if err is not None:
            log.error("Delivery failed: %s", err)

    def close(self) -> None:
        self._producer.flush(10)


producer = EventProducer()
