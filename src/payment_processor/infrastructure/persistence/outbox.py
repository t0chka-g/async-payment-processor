"""Репозиторий Outbox: вставка, claim, fencing публикации и retry"""

from dataclasses import dataclass
from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from payment_processor.infrastructure.persistence.models import OutboxModel
from payment_processor.infrastructure.persistence.session import updated_one


@dataclass(frozen=True, slots=True)
class NewOutboxEvent:
    """Данные нового Outbox-события"""

    id: UUID
    aggregate_id: UUID
    event_type: str
    event_version: int
    payload: dict[str, object]
    routing_key: str
    correlation_id: UUID
    deduplication_key: str
    available_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class OutboxEvent:
    """Прочитанное Outbox-событие"""

    id: UUID
    aggregate_id: UUID
    event_type: str
    event_version: int
    payload: dict[str, object]
    routing_key: str
    correlation_id: UUID
    deduplication_key: str
    created_at: datetime
    available_at: datetime
    published_at: datetime | None
    publish_attempts: int
    last_error: str | None
    claim_token: UUID | None
    claim_until: datetime | None


def _event_from_model(row: OutboxModel) -> OutboxEvent:
    """Собирает OutboxEvent из ORM-модели"""
    return OutboxEvent(
        id=row.id,
        aggregate_id=row.aggregate_id,
        event_type=row.event_type,
        event_version=row.event_version,
        payload=dict(row.payload),
        routing_key=row.routing_key,
        correlation_id=row.correlation_id,
        deduplication_key=row.deduplication_key,
        created_at=row.created_at,
        available_at=row.available_at,
        published_at=row.published_at,
        publish_attempts=row.publish_attempts,
        last_error=row.last_error,
        claim_token=row.claim_token,
        claim_until=row.claim_until,
    )


class OutboxRepository:
    """Атомарные операции над таблицей outbox без самостоятельного commit"""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def insert_event(self, event: NewOutboxEvent) -> OutboxEvent | None:
        """Вставляет событие или возвращает None при конфликте deduplication_key"""
        values: dict[str, object] = {
            "id": event.id,
            "aggregate_id": event.aggregate_id,
            "event_type": event.event_type,
            "event_version": event.event_version,
            "payload": event.payload,
            "routing_key": event.routing_key,
            "correlation_id": event.correlation_id,
            "deduplication_key": event.deduplication_key,
            "created_at": func.clock_timestamp(),
        }
        if event.available_at is None:
            values["available_at"] = func.clock_timestamp()
        else:
            values["available_at"] = event.available_at

        statement = (
            insert(OutboxModel)
            .values(**values)
            .on_conflict_do_nothing(index_elements=["deduplication_key"])
            .returning(OutboxModel)
        )
        row = await self._session.scalar(statement)
        if row is None:
            return None
        return _event_from_model(row)

    async def has_unpublished_event(
        self,
        aggregate_id: UUID,
        event_types: tuple[str, ...],
    ) -> bool:
        """Показывает, что у платежа есть неопубликованное continuation-событие"""
        row = await self._session.scalar(
            select(OutboxModel.id)
            .where(
                OutboxModel.aggregate_id == aggregate_id,
                OutboxModel.published_at.is_(None),
                OutboxModel.event_type.in_(event_types),
            )
            .limit(1)
        )
        return row is not None

    async def get_by_deduplication_key(
        self,
        deduplication_key: str,
    ) -> OutboxEvent | None:
        """Возвращает событие по ключу дедупликации"""
        row = await self._session.scalar(
            select(OutboxModel).where(
                OutboxModel.deduplication_key == deduplication_key
            )
        )
        if row is None:
            return None
        return _event_from_model(row)

    async def claim_batch(
        self,
        *,
        batch_size: int,
        claim_ttl_seconds: float,
    ) -> list[OutboxEvent]:
        """Захватывает ограниченную пачку доступных неопубликованных событий"""
        selected = (
            select(OutboxModel.id)
            .where(
                OutboxModel.published_at.is_(None),
                OutboxModel.available_at <= func.clock_timestamp(),
                or_(
                    OutboxModel.claim_until.is_(None),
                    OutboxModel.claim_until <= func.clock_timestamp(),
                ),
            )
            .order_by(
                OutboxModel.available_at,
                OutboxModel.created_at,
                OutboxModel.id,
            )
            .limit(batch_size)
            .with_for_update(skip_locked=True)
        )
        ids = list(await self._session.scalars(selected))
        claimed: list[OutboxEvent] = []
        for event_id in ids:
            token = uuid4()
            statement = (
                update(OutboxModel)
                .where(
                    OutboxModel.id == event_id,
                    OutboxModel.published_at.is_(None),
                )
                .values(
                    claim_token=token,
                    claim_until=func.clock_timestamp()
                    + func.make_interval(0, 0, 0, 0, 0, 0, claim_ttl_seconds),
                )
                .returning(OutboxModel)
            )
            row = await self._session.scalar(statement)
            if row is not None:
                claimed.append(_event_from_model(row))
        return claimed

    async def get_claimed_event(
        self,
        event_id: UUID,
        claim_token: UUID,
    ) -> OutboxEvent | None:
        """Возвращает событие только при действующем совпадающем claim token"""
        row = await self._session.scalar(
            select(OutboxModel).where(
                OutboxModel.id == event_id,
                OutboxModel.claim_token == claim_token,
                OutboxModel.published_at.is_(None),
                OutboxModel.claim_until > func.clock_timestamp(),
            )
        )
        if row is None:
            return None
        return _event_from_model(row)

    async def finalize_publication(
        self,
        event_id: UUID,
        claim_token: UUID,
    ) -> bool:
        """Отмечает событие опубликованным только для владельца claim"""
        statement = (
            update(OutboxModel)
            .where(
                OutboxModel.id == event_id,
                OutboxModel.claim_token == claim_token,
                OutboxModel.published_at.is_(None),
            )
            .values(
                published_at=func.clock_timestamp(),
                claim_token=None,
                claim_until=None,
            )
        )
        outcome = await self._session.execute(statement)
        return updated_one(outcome)

    async def schedule_publication_failure(
        self,
        event_id: UUID,
        claim_token: UUID,
        *,
        delay_seconds: float,
        last_error: str,
    ) -> bool:
        """Освобождает claim и откладывает повторную публикацию"""
        statement = (
            update(OutboxModel)
            .where(
                OutboxModel.id == event_id,
                OutboxModel.claim_token == claim_token,
                OutboxModel.published_at.is_(None),
            )
            .values(
                publish_attempts=OutboxModel.publish_attempts + 1,
                last_error=last_error,
                claim_token=None,
                claim_until=None,
                available_at=func.clock_timestamp()
                + func.make_interval(0, 0, 0, 0, 0, 0, delay_seconds),
            )
        )
        outcome = await self._session.execute(statement)
        return updated_one(outcome)
