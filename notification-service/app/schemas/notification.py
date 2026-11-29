from datetime import datetime

from pydantic import BaseModel

from ..domain.enums import NotificationType


class NotificationResponse(BaseModel):
    account_id: str
    type: NotificationType
    message: str
    transaction_id: str
    event_type: str
    read: bool
    created_at: datetime
