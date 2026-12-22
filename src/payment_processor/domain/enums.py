"""Перечисления бизнес-статусов, валют и технического состояния webhook"""

from enum import StrEnum


class PaymentStatus(StrEnum):
    """Бизнес-статус платежа"""

    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class Currency(StrEnum):
    """Поддерживаемая валюта платежа"""

    RUB = "RUB"
    USD = "USD"
    EUR = "EUR"


class WebhookStatus(StrEnum):
    """Техническое состояние доставки webhook"""

    NOT_READY = "not_ready"
    PENDING = "pending"
    DELIVERED = "delivered"
    EXHAUSTED = "exhausted"


class ErrorCategory(StrEnum):
    """Категория ошибки, определяющая дальнейшее поведение обработчика"""

    BUSINESS = "business"
    TRANSIENT = "transient"
    PERMANENT = "permanent"
