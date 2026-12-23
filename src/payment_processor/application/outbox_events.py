"""Сборка Outbox-событий retry, recovery и окончательного отказа"""

from datetime import datetime
from uuid import UUID, uuid4

from payment_processor.application.contracts import OutboxInsert
from payment_processor.application.dlq import build_dead_letter_envelope
from payment_processor.application.events import (
    SUPPORTED_EVENT_VERSION,
    EventType,
    build_event_envelope,
    routing_key_for,
)
from payment_processor.domain.policies import (
    processing_dead_deduplication_key,
    processing_recover_deduplication_key,
    processing_retry_deduplication_key,
    webhook_dead_deduplication_key,
    webhook_recover_deduplication_key,
    webhook_retry_deduplication_key,
)

PROCESSING_CONTINUATION_TYPES = (
    EventType.PAYMENT_CREATED.value,
    EventType.PROCESSING_RETRY.value,
)
WEBHOOK_CONTINUATION_TYPES = (EventType.WEBHOOK_RETRY.value,)


def build_processing_retry_event(
    *,
    payment_id: UUID,
    correlation_id: UUID,
    generation: int,
    occurred_at: datetime,
    available_at: datetime,
) -> OutboxInsert:
    """Собирает отложенное retry-событие процессинга"""
    return _work_event(
        payment_id=payment_id,
        correlation_id=correlation_id,
        event_type=EventType.PROCESSING_RETRY,
        occurred_at=occurred_at,
        available_at=available_at,
        deduplication_key=processing_retry_deduplication_key(payment_id, generation),
    )


def build_webhook_retry_event(
    *,
    payment_id: UUID,
    correlation_id: UUID,
    generation: int,
    occurred_at: datetime,
    available_at: datetime,
) -> OutboxInsert:
    """Собирает отложенное retry-событие webhook"""
    return _work_event(
        payment_id=payment_id,
        correlation_id=correlation_id,
        event_type=EventType.WEBHOOK_RETRY,
        occurred_at=occurred_at,
        available_at=available_at,
        deduplication_key=webhook_retry_deduplication_key(payment_id, generation),
    )


def build_processing_recover_event(
    *,
    payment_id: UUID,
    correlation_id: UUID,
    generation: int,
    occurred_at: datetime,
    available_at: datetime,
) -> OutboxInsert:
    """Собирает recovery-событие процессинга текущего generation"""
    return _work_event(
        payment_id=payment_id,
        correlation_id=correlation_id,
        event_type=EventType.PROCESSING_RETRY,
        occurred_at=occurred_at,
        available_at=available_at,
        deduplication_key=processing_recover_deduplication_key(payment_id, generation),
    )


def build_webhook_recover_event(
    *,
    payment_id: UUID,
    correlation_id: UUID,
    generation: int,
    occurred_at: datetime,
    available_at: datetime,
) -> OutboxInsert:
    """Собирает recovery-событие webhook текущего generation"""
    return _work_event(
        payment_id=payment_id,
        correlation_id=correlation_id,
        event_type=EventType.WEBHOOK_RETRY,
        occurred_at=occurred_at,
        available_at=available_at,
        deduplication_key=webhook_recover_deduplication_key(payment_id, generation),
    )


def build_processing_dead_event(
    *,
    payment_id: UUID,
    correlation_id: UUID,
    attempts: int,
    error_code: str,
    error_category: str,
    failed_at: datetime,
    original_event_type: str,
    original_event_version: int,
) -> OutboxInsert:
    """Собирает DLQ Outbox-событие окончательного отказа процессинга"""
    return _dead_event(
        payment_id=payment_id,
        correlation_id=correlation_id,
        event_type=EventType.PROCESSING_DEAD,
        operation="processing",
        attempts=attempts,
        error_code=error_code,
        error_category=error_category,
        failed_at=failed_at,
        original_event_type=original_event_type,
        original_event_version=original_event_version,
        deduplication_key=processing_dead_deduplication_key(payment_id),
    )


def build_webhook_dead_event(
    *,
    payment_id: UUID,
    correlation_id: UUID,
    attempts: int,
    error_code: str,
    error_category: str,
    failed_at: datetime,
    original_event_type: str,
    original_event_version: int,
) -> OutboxInsert:
    """Собирает DLQ Outbox-событие окончательного отказа webhook"""
    return _dead_event(
        payment_id=payment_id,
        correlation_id=correlation_id,
        event_type=EventType.WEBHOOK_DEAD,
        operation="webhook",
        attempts=attempts,
        error_code=error_code,
        error_category=error_category,
        failed_at=failed_at,
        original_event_type=original_event_type,
        original_event_version=original_event_version,
        deduplication_key=webhook_dead_deduplication_key(payment_id),
    )


def _work_event(
    *,
    payment_id: UUID,
    correlation_id: UUID,
    event_type: EventType,
    occurred_at: datetime,
    available_at: datetime,
    deduplication_key: str,
) -> OutboxInsert:
    """Собирает рабочее Outbox-событие с заданным available_at"""
    event_id = uuid4()
    envelope = build_event_envelope(
        event_id=event_id,
        event_type=event_type,
        occurred_at=occurred_at,
        correlation_id=correlation_id,
        payment_id=payment_id,
    )
    return OutboxInsert(
        id=event_id,
        aggregate_id=payment_id,
        event_type=envelope.event_type.value,
        event_version=envelope.event_version,
        payload=envelope.to_payload(),
        routing_key=routing_key_for(envelope.event_type),
        correlation_id=correlation_id,
        deduplication_key=deduplication_key,
        available_at=available_at,
    )


def _dead_event(
    *,
    payment_id: UUID,
    correlation_id: UUID,
    event_type: EventType,
    operation: str,
    attempts: int,
    error_code: str,
    error_category: str,
    failed_at: datetime,
    original_event_type: str,
    original_event_version: int,
    deduplication_key: str,
) -> OutboxInsert:
    """Собирает диагностическое DLQ-событие для известного платежа"""
    event_id = uuid4()
    envelope = build_dead_letter_envelope(
        event_id=event_id,
        payment_id=payment_id,
        operation=operation,
        attempts=attempts,
        error_category=error_category,
        error_code=error_code,
        failed_at=failed_at,
        original_event_type=original_event_type,
        original_event_version=original_event_version,
    )
    return OutboxInsert(
        id=event_id,
        aggregate_id=payment_id,
        event_type=event_type.value,
        event_version=SUPPORTED_EVENT_VERSION,
        payload=envelope.to_payload(),
        routing_key=routing_key_for(event_type),
        correlation_id=correlation_id,
        deduplication_key=deduplication_key,
        available_at=failed_at,
    )
