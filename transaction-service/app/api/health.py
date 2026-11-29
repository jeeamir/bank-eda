from fastapi import APIRouter, FastAPI

from ..core.config import settings

router = APIRouter(tags=["health"])

@router.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "service": settings.service_name}

