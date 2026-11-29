from fastapi import APIRouter, HTTPException

from ..schemas.account import AccountDetails, AccountResponse
from ..services import account_service

router = APIRouter(prefix="/accounts", tags=["accounts"])


@router.get("", response_model=list[AccountResponse])
def list_accounts():
    return account_service.list_accounts()


@router.get("/{account_id}", response_model=AccountDetails)
def get_account(account_id: str):
    account = account_service.get_account(account_id)
    if account is None:
        raise HTTPException(status_code=404, detail="Account not found")
    return account
