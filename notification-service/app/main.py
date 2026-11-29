from contextlib import asynccontextmanager

from fastapi import FastAPI

from .api import health, notifications
from .core.config import settings
from .core.logging import get_logger, setup_logging
from .db import init_indexes, wait_for_db
from .messaging.consumer import EventConsumer
from .services import notification_service

setup_logging()
log = get_logger()


@asynccontextmanager
async def lifespan(app: FastAPI):
    wait_for_db()
    init_indexes()
    consumer = EventConsumer(
        [settings.topic_fraud_results, settings.topic_account_events],
        notification_service.handle_event,
    )
    consumer.start()
    log.info("Notification service started")
    yield
    consumer.stop()
    log.info("Notification service stopped")


app = FastAPI(title="Notification Service", version="1.0.0", lifespan=lifespan)

app.include_router(health.router)
app.include_router(notifications.router)
