from enum import Enum


class TransactionStatus(str, Enum):
    PENDING = "PENDING"
    FRAUD_CHECK_PASSED = "FRAUD_CHECK_PASSED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    REJECTED_FRAUD = "REJECTED_FRAUD"


class EventType(str, Enum):
    TRANSACTION_CREATED = "TransactionCreated"
    TRANSACTION_APPROVED = "TransactionApproved"
    FRAUD_DETECTED = "FraudDetected"
    TRANSFER_COMPLETED = "TransferCompleted"
    TRANSFER_FAILED = "TransferFailed"