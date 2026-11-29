from enum import Enum


class EventType(str, Enum):
    TRANSACTION_APPROVED = "TransactionApproved"
    TRANSFER_COMPLETED = "TransferCompleted"
    TRANSFER_FAILED = "TransferFailed"


class TransferResult(str, Enum):
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class FailureReason(str, Enum):
    INSUFFICIENT_FUNDS = "INSUFFICIENT_FUNDS"
    SENDER_ACCOUNT_NOT_FOUND = "SENDER_ACCOUNT_NOT_FOUND"
    RECEIVER_ACCOUNT_NOT_FOUND = "RECEIVER_ACCOUNT_NOT_FOUND"


class EntryType(str, Enum):
    DEBIT = "DEBIT"
    CREDIT = "CREDIT"
