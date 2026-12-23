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

    async def schedule_processing_retry(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
        delay_seconds: float,
        error_code: str,
    ) -> bool:
        """Атомарно ставит retry-gate и Outbox retry-событие"""

    async def exhaust_processing(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
        error_code: str,
        error_category: str,
        original_event_type: str,
        original_event_version: int,
    ) -> bool:
        """Атомарно фиксирует exhaustion процессинга и DLQ Outbox-событие"""

    async def exhaust_processing_if_unowned(
        self,
        payment_id: UUID,
        *,
        error_code: str,
        error_category: str,
        original_event_type: str,
        original_event_version: int,
        max_attempts: int,
    ) -> bool:
        """Исчерпывает процессинг без действующего владельца и пишет DLQ"""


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

    async def schedule_webhook_retry(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
        delay_seconds: float,
        error_code: str,
    ) -> bool:
        """Атомарно ставит webhook retry-gate и Outbox retry-событие"""

    async def exhaust_webhook(
        self,
        payment_id: UUID,
        *,
        token: UUID,
        generation: int,
        error_code: str,
        error_category: str,
        original_event_type: str,
        original_event_version: int,
    ) -> bool:
        """Атомарно фиксирует exhaustion webhook и DLQ Outbox-событие"""

    async def exhaust_webhook_if_unowned(
        self,
        payment_id: UUID,
        *,
        error_code: str,
        error_category: str,
        original_event_type: str,
        original_event_version: int,
        max_attempts: int,
    ) -> bool:
        """Исчерпывает webhook без действующего владельца и пишет DLQ"""


class DeadLetterPublisher(Protocol):
    """Подтвержденная прямая публикация диагностического DLQ-сообщения"""

    async def publish_dead_letter(self, payload: dict[str, object]) -> None:
        """Публикует DLQ envelope и ждет publisher confirm"""


class RecoveryStore(Protocol):
    """Выборка и транзакционное восстановление незавершенных операций"""

    async def list_recovery_candidate_ids(self, *, batch_size: int) -> list[UUID]:
        """Возвращает ограниченную пачку кандидатов recovery"""

    async def recover_payment(self, payment_id: UUID, *, max_attempts: int) -> bool:
        """Блокирует платеж и атомарно планирует continuation либо DLQ"""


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
