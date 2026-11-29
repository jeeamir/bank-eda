from contextlib import asynccontextmanager

from fastapi import FastAPI

from .api import accounts, health
from .core.config import settings
from .core.logging import get_logger, setup_logging
from .db import wait_for_db
from .messaging.consumer import EventConsumer
from .messaging.producer import producer
from .services import account_service

setup_logging()
log = get_logger()


@asynccontextmanager
async def lifespan(app: FastAPI):
    wait_for_db()
    consumer = EventConsumer([settings.topic_fraud_results], account_service.handle_event)
    consumer.start()
    log.info("Account service started")
    yield
    consumer.stop()
    producer.close()
    log.info("Account service stopped")


app = FastAPI(title="Account Service", version="1.0.0", lifespan=lifespan)

app.include_router(health.router)
app.include_router(accounts.router)
