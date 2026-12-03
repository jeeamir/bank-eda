from enum import Enum


class EventType(str, Enum):
    TRANSACTION_CREATED = "TransactionCreated"
    TRANSACTION_APPROVED = "TransactionApproved"
    FRAUD_DETECTED = "FraudDetected"


class Decision(str, Enum):
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"