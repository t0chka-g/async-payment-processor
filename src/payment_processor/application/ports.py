"""Порты прикладного слоя для persistence без зависимости от SQLAlchemy"""

from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from datetime import datetime
from typing import Protocol
from uuid import UUID

from payment_processor.application.contracts import (
    OutboxInsert,
    PaymentInsert,
    ProcessingLease,
    WebhookHttpResult,
    WebhookLease,
)
from payment_processor.domain.entities import Payment
from payment_processor.domain.enums import PaymentStatus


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


class ProcessingPayments(Protocol):
    """Чтение платежа, захват processing lease и fenced-финализация"""

    async def get_by_id(self, payment_id: UUID) -> Payment | None:
        """Возвращает платеж по идентификатору"""

    async def current_time(self) -> datetime:
        """Возвращает авторитетное время PostgreSQL"""

    async def acquire_processing_lease(
        self,
        payment_id: UUID,
        *,
        lease_ttl_seconds: float,
    ) -> ProcessingLease | None:
        """Атомарно получает processing lease, если операция eligible"""

    async def finalize_processing(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
        result: PaymentStatus,
        webhook_event_id: UUID,
    ) -> bool:
        """Фиксирует терминальный результат при совпадении fencing"""


class PaymentGateway(Protocol):
    """Эмуляция платежного шлюза вне транзакции"""

    async def process(self, payment_id: UUID) -> PaymentStatus:
        """Возвращает терминальный исход для payment_id"""


class WebhookPayments(Protocol):
    """Чтение платежа, захват webhook lease и fenced-финализация доставки"""

    async def get_by_id(self, payment_id: UUID) -> Payment | None:
        """Возвращает платеж по идентификатору"""

    async def current_time(self) -> datetime:
        """Возвращает авторитетное время PostgreSQL"""

    async def acquire_webhook_lease(
        self,
        payment_id: UUID,
        *,
        lease_ttl_seconds: float,
    ) -> WebhookLease | None:
        """Атомарно получает webhook lease, если операция eligible"""

    async def finalize_webhook_delivery(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
    ) -> bool:
        """Фиксирует успешную доставку при совпадении fencing"""


class WebhookSender(Protocol):
    """Контролируемая HTTP-доставка webhook вне транзакции"""

    async def send(
        self,
        url: str,
        *,
        headers: dict[str, str],
        body: bytes,
    ) -> WebhookHttpResult:
        """Отправляет уведомление и возвращает классифицированный исход"""


type UnitOfWorkFactory = Callable[[], AbstractAsyncContextManager[UnitOfWork]]
type PaymentReaderFactory = Callable[[], AbstractAsyncContextManager[PaymentReader]]
