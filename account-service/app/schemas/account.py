from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel

from ..domain.enums import EntryType


class AccountResponse(BaseModel):
    account_id: str
    owner_name: str
    balance: Decimal
    currency: str
    updated_at: datetime


class LedgerEntry(BaseModel):
    transaction_id: str
    entry_type: EntryType
    amount: Decimal
    balance_after: Decimal
    created_at: datetime


class AccountDetails(AccountResponse):
    ledger: list[LedgerEntry] = []
