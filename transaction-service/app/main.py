from contextlib import asynccontextmanager

from fastapi import FastAPI

from .api import health
from .core.logging import get_logger, setup_logging
from .db import wait_for_db

setup_logging()
log = get_logger()


@asynccontextmanager
async def lifespan(app: FastAPI):
    wait_for_db()
    log.info("Transaction service started")
    yield
    log.info("Transaction service stopped")

app = FastAPI(title="Transaction Service", version="1.0.0", lifespan=lifespan)

app.include_router(health.router)

