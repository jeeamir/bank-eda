from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, Field

from ..domain.enums import TransactionStatus


class TransferRequest(BaseModel):
    from_account: str = Field(min_length=1, max_length=20, examples=["ACC-1001"])
    to_account: str = Field(min_length=1, max_length=20, examples=["ACC-1002"])
    amount: Decimal = Field(gt=0, max_digits=14, decimal_places=2, examples=[15000])
    description: str | None = Field(default=None, max_length=255, examples=["Lunch money"])


class StatusHistoryItem(BaseModel):
    status: TransactionStatus
    reason: str | None
    changed_at: datetime


class TransactionResponse(BaseModel):
    id: UUID
    from_account: str
    to_account: str
    amount: Decimal
    currency: str
    description: str | None
    status: TransactionStatus
    risk_score: int | None
    failure_reason: str | None
    created_at: datetime
    updated_at: datetime


class TransactionDetails(TransactionResponse):
    history: list[StatusHistoryItem] = []