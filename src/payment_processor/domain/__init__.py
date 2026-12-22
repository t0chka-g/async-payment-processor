"""Инварианты платежа и допустимые переходы статусов"""

from payment_processor.domain.entities import Payment, parse_currency, validate_amount
from payment_processor.domain.enums import (
    Currency,
    ErrorCategory,
    PaymentStatus,
    WebhookStatus,
)
from payment_processor.domain.errors import (
    DomainError,
    IdempotencyConflict,
    InvalidPayment,
    InvalidStateTransition,
)
from payment_processor.domain.policies import MAX_ATTEMPTS
from payment_processor.domain.transitions import (
    is_terminal_payment_status,
    is_terminal_webhook_status,
    transition_payment_status,
    transition_webhook_status,
)

__all__ = [
    "MAX_ATTEMPTS",
    "Currency",
    "DomainError",
    "ErrorCategory",
    "IdempotencyConflict",
    "InvalidPayment",
    "InvalidStateTransition",
    "Payment",
    "PaymentStatus",
    "WebhookStatus",
    "is_terminal_payment_status",
    "is_terminal_webhook_status",
    "parse_currency",
    "transition_payment_status",
    "transition_webhook_status",
    "validate_amount",
]
