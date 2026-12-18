from contextlib import asynccontextmanager

from fastapi import FastAPI

from .api import health, transactions
from .core.config import settings
from .core.logging import get_logger, setup_logging
from .db import wait_for_db
from .messaging.consumer import EventConsumer
from .messaging.outbox_relay import relay
from .messaging.producer import producer
from .services import transaction_service
setup_logging()
log = get_logger()


@asynccontextmanager
async def lifespan(app: FastAPI):
    wait_for_db()
    consumer = EventConsumer(
        [settings.topic_fraud_results, settings.topic_account_events],
        transaction_service.handle_event,
    )
    consumer.start()
    relay.start()
    log.info("Transaction service started")
    yield
    relay.stop()
    consumer.stop()
    producer.close()
    log.info("Transaction service stopped")


app = FastAPI(title="Transaction Service", version="1.0.0", lifespan=lifespan)

app.include_router(health.router)
app.include_router(transactions.router)


