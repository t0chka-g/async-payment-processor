"""Допустимые переходы бизнес-статуса платежа и технического статуса webhook"""

from payment_processor.domain.enums import PaymentStatus, WebhookStatus
from payment_processor.domain.errors import InvalidStateTransition

_PAYMENT_TRANSITIONS: dict[PaymentStatus, frozenset[PaymentStatus]] = {
    PaymentStatus.PENDING: frozenset({PaymentStatus.SUCCEEDED, PaymentStatus.FAILED}),
    PaymentStatus.SUCCEEDED: frozenset(),
    PaymentStatus.FAILED: frozenset(),
}

_WEBHOOK_TRANSITIONS: dict[WebhookStatus, frozenset[WebhookStatus]] = {
    WebhookStatus.NOT_READY: frozenset({WebhookStatus.PENDING}),
    WebhookStatus.PENDING: frozenset(
        {WebhookStatus.DELIVERED, WebhookStatus.EXHAUSTED}
    ),
    WebhookStatus.DELIVERED: frozenset(),
    WebhookStatus.EXHAUSTED: frozenset(),
}

TERMINAL_PAYMENT_STATUSES = frozenset({PaymentStatus.SUCCEEDED, PaymentStatus.FAILED})
TERMINAL_WEBHOOK_STATUSES = frozenset(
    {WebhookStatus.DELIVERED, WebhookStatus.EXHAUSTED}
)


def is_terminal_payment_status(status: PaymentStatus) -> bool:
    """Показывает, что бизнес-статус платежа терминальный"""
    return status in TERMINAL_PAYMENT_STATUSES


def is_terminal_webhook_status(status: WebhookStatus) -> bool:
    """Показывает, что статус webhook терминальный"""
    return status in TERMINAL_WEBHOOK_STATUSES


def transition_payment_status(
    current: PaymentStatus,
    target: PaymentStatus,
) -> PaymentStatus:
    """Выполняет разрешенный переход бизнес-статуса платежа

    Args:
        current: Текущий статус
        target: Целевой статус

    Returns:
        Целевой статус после успешного перехода

    Raises:
        InvalidStateTransition: Если переход запрещен
    """
    if target not in _PAYMENT_TRANSITIONS[current]:
        raise InvalidStateTransition(
            f"Payment transition {current} -> {target} is not allowed"
        )
    return target


def transition_webhook_status(
    current: WebhookStatus,
    target: WebhookStatus,
) -> WebhookStatus:
    """Выполняет разрешенный переход технического статуса webhook

    Args:
        current: Текущий статус
        target: Целевой статус

    Returns:
        Целевой статус после успешного перехода

    Raises:
        InvalidStateTransition: Если переход запрещен
    """
    if target not in _WEBHOOK_TRANSITIONS[current]:
        raise InvalidStateTransition(
            f"Webhook transition {current} -> {target} is not allowed"
        )
    return target
