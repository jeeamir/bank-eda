from fastapi import APIRouter, Query

from ..schemas.notification import NotificationResponse
from ..services import notification_service

router = APIRouter(prefix="/notifications", tags=["notifications"])


@router.get("", response_model=list[NotificationResponse])
def list_notifications(account_id: str | None = None, limit: int = Query(default=20, ge=1, le=100)):
    return notification_service.list_notifications(account_id, limit)
