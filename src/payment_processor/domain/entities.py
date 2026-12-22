"""Доменные сущности платежа и денежная валидация"""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from payment_processor.domain.enums import Currency, PaymentStatus, WebhookStatus
from payment_processor.domain.errors import InvalidPayment

MAX_AMOUNT_INTEGER_DIGITS = 16
MAX_AMOUNT_FRACTIONAL_DIGITS = 2
AMOUNT_QUANTUM = Decimal("0.01")


def validate_amount(amount: object) -> Decimal:
    """Проверяет сумму платежа и возвращает Decimal с двумя дробными разрядами

    Args:
        amount: Кандидат суммы; float запрещен

    Returns:
        Положительная сумма с точностью до копеек

    Raises:
        InvalidPayment: Если сумма недопустима
    """
    if isinstance(amount, float):
        raise InvalidPayment("Amount must not use float")
    if not isinstance(amount, Decimal):
        raise InvalidPayment("Amount must be Decimal")
    if not amount.is_finite():
        raise InvalidPayment("Amount must be a finite decimal")
    if amount <= 0:
        raise InvalidPayment("Amount must be greater than zero")

    exponent = amount.as_tuple().exponent
    if not isinstance(exponent, int):
        raise InvalidPayment("Amount must be a finite decimal")
    if exponent < -MAX_AMOUNT_FRACTIONAL_DIGITS:
        raise InvalidPayment("Amount must not have more than two fractional digits")

    integer_digits = _integer_digit_count(amount)
    if integer_digits > MAX_AMOUNT_INTEGER_DIGITS:
        raise InvalidPayment("Amount exceeds maximum integer digits")

    return amount.quantize(AMOUNT_QUANTUM)


def parse_currency(value: str) -> Currency:
    """Преобразует код валюты в доменное перечисление

    Args:
        value: Код валюты

    Returns:
        Поддерживаемая валюта

    Raises:
        InvalidPayment: Если валюта не поддерживается
    """
    try:
        return Currency(value)
    except ValueError as exc:
        raise InvalidPayment("Unsupported currency") from exc


def _integer_digit_count(amount: Decimal) -> int:
    """Считает число цифр целой части без нормализации через float"""
    _sign, digits, exponent = amount.as_tuple()
    if not isinstance(exponent, int):
        raise InvalidPayment("Amount must be a finite decimal")
    digit_count = len(digits)
    if exponent >= 0:
        return digit_count + exponent
    integer_digits = digit_count + exponent
    return max(integer_digits, 0)


@dataclass(frozen=True, slots=True)
class Payment:
    """Авторитетное состояние платежа, включая технические поля исполнения"""

    id: UUID
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, object]
    status: PaymentStatus
    idempotency_key: str
    request_fingerprint: str
    webhook_url: str
    correlation_id: UUID
    created_at: datetime
    processed_at: datetime | None
    updated_at: datetime
    processing_token: UUID | None
    processing_lease_until: datetime | None
    processing_attempts: int
    processing_generation: int
    processing_next_attempt_at: datetime | None
    processing_exhausted_at: datetime | None
    processing_last_error_code: str | None
    webhook_status: WebhookStatus
    webhook_attempts: int
    webhook_event_id: UUID | None
    webhook_delivered_at: datetime | None
    webhook_token: UUID | None
    webhook_lease_until: datetime | None
    webhook_generation: int
    webhook_next_attempt_at: datetime | None
    webhook_last_error_code: str | None

    def __post_init__(self) -> None:
        """Проверяет денежные инварианты сохраненной сущности"""
        object.__setattr__(self, "amount", validate_amount(self.amount))
        if not isinstance(self.currency, Currency):
            object.__setattr__(self, "currency", parse_currency(str(self.currency)))
