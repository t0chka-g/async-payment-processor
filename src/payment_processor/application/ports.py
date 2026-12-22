"""Порты прикладного слоя для persistence без зависимости от SQLAlchemy"""

from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from typing import Protocol
from uuid import UUID

from payment_processor.application.contracts import OutboxInsert, PaymentInsert
from payment_processor.domain.entities import Payment


class PaymentStore(Protocol):
    """Чтение и идемпотентная вставка платежей"""

    async def get_by_id(self, payment_id: UUID) -> Payment | None:
        """Возвращает платеж по идентификатору"""

    async def get_by_idempotency_key(self, idempotency_key: str) -> Payment | None:
        """Возвращает платеж по ключу идемпотентности"""

    async def insert_idempotent(self, payment: PaymentInsert) -> Payment | None:
        """Вставляет платеж или возвращает None при конфликте ключа"""


class OutboxStore(Protocol):
    """Вставка Outbox-событий"""

    async def insert_event(self, event: OutboxInsert) -> object | None:
        """Вставляет событие или возвращает None при конфликте дедупликации"""


class UnitOfWork(Protocol):
    """Транзакционная граница создания платежа и Outbox-события"""

    payments: PaymentStore
    outbox: OutboxStore


class PaymentReader(Protocol):
    """Чтение платежа вне пишущей транзакции"""

    async def get_by_id(self, payment_id: UUID) -> Payment | None:
        """Возвращает платеж по идентификатору"""


type UnitOfWorkFactory = Callable[[], AbstractAsyncContextManager[UnitOfWork]]
type PaymentReaderFactory = Callable[[], AbstractAsyncContextManager[PaymentReader]]
