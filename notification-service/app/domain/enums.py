from enum import Enum


class EventType(str, Enum):
    FRAUD_DETECTED = "FraudDetected"
    TRANSFER_COMPLETED = "TransferCompleted"
    TRANSFER_FAILED = "TransferFailed"


class NotificationType(str, Enum):
    SECURITY_ALERT = "SECURITY_ALERT"
    DEBIT = "DEBIT"
    CREDIT = "CREDIT"
    TRANSFER_FAILED = "TRANSFER_FAILED"
