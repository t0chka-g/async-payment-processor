"""Доменные ошибки инвариантов платежа и идемпотентности"""


class DomainError(Exception):
    """Базовая ошибка доменного слоя"""


class InvalidPayment(DomainError):
    """Платеж нарушает денежные или структурные инварианты"""


class InvalidStateTransition(DomainError):
    """Запрошенный переход статуса запрещен"""


class IdempotencyConflict(DomainError):
    """Повторный ключ идемпотентности сопровождается другим fingerprint"""
