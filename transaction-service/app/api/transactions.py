from uuid import UUID

from fastapi import APIRouter, HTTPException

from ..schemas.transaction import TransactionResponse, TransferRequest, TransactionDetails
from ..services import transaction_service

router = APIRouter(prefix="/transactions", tags=["transactions"])

@router.post("", status_code=202, response_model=TransactionResponse)
def create_transfer(req: TransferRequest):
    try:
        return transaction_service.create_transfer(req)
    except transaction_service.SameAccountError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.get("/{tx_id}", response_model=TransactionDetails)
def get_transfer(tx_id: UUID):
    result = transaction_service.get_transfer(tx_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Transaction Not Found")
    return result