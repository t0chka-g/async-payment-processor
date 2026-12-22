"""SQLAlchemy-модели таблиц payments и outbox"""

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.types import Uuid

from payment_processor.domain.policies import MAX_ATTEMPTS


class Base(DeclarativeBase):
    """Базовый класс декларативных моделей"""


class PaymentModel(Base):
    """Строка таблицы payments"""

    __tablename__ = "payments"
    __table_args__ = (
        UniqueConstraint("idempotency_key", name="uq_payments_idempotency_key"),
        CheckConstraint("amount > 0", name="ck_payments_amount_positive"),
        CheckConstraint(
            "currency IN ('RUB', 'USD', 'EUR')",
            name="ck_payments_currency",
        ),
        CheckConstraint(
            "status IN ('pending', 'succeeded', 'failed')",
            name="ck_payments_status",
        ),
        CheckConstraint(
            "webhook_status IN ('not_ready', 'pending', 'delivered', 'exhausted')",
            name="ck_payments_webhook_status",
        ),
        CheckConstraint(
            f"processing_attempts >= 0 AND processing_attempts <= {MAX_ATTEMPTS}",
            name="ck_payments_processing_attempts",
        ),
        CheckConstraint(
            f"webhook_attempts >= 0 AND webhook_attempts <= {MAX_ATTEMPTS}",
            name="ck_payments_webhook_attempts",
        ),
        CheckConstraint(
            "processing_generation >= 0",
            name="ck_payments_processing_generation",
        ),
        CheckConstraint(
            "webhook_generation >= 0",
            name="ck_payments_webhook_generation",
        ),
        CheckConstraint(
            "("
            "status = 'pending' AND processed_at IS NULL"
            ") OR ("
            "status IN ('succeeded', 'failed') AND processed_at IS NOT NULL"
            ")",
            name="ck_payments_processed_at",
        ),
        CheckConstraint(
            "processing_exhausted_at IS NULL OR status = 'pending'",
            name="ck_payments_exhausted_pending",
        ),
        CheckConstraint(
            "("
            "status = 'pending' AND webhook_status = 'not_ready'"
            ") OR ("
            "status IN ('succeeded', 'failed') AND webhook_status <> 'not_ready'"
            ")",
            name="ck_payments_webhook_ready_after_terminal",
        ),
        CheckConstraint(
            "("
            "webhook_status = 'delivered' AND webhook_delivered_at IS NOT NULL"
            ") OR ("
            "webhook_status <> 'delivered' AND webhook_delivered_at IS NULL"
            ")",
            name="ck_payments_delivered_at",
        ),
        CheckConstraint(
            "(processing_token IS NULL) = (processing_lease_until IS NULL)",
            name="ck_payments_processing_lease_pair",
        ),
        CheckConstraint(
            "(webhook_token IS NULL) = (webhook_lease_until IS NULL)",
            name="ck_payments_webhook_lease_pair",
        ),
        CheckConstraint(
            "char_length(description) BETWEEN 1 AND 1024",
            name="ck_payments_description_length",
        ),
        CheckConstraint(
            "char_length(idempotency_key) BETWEEN 1 AND 128",
            name="ck_payments_idempotency_key_length",
        ),
        CheckConstraint(
            "char_length(request_fingerprint) = 64",
            name="ck_payments_fingerprint_length",
        ),
        CheckConstraint(
            "char_length(webhook_url) BETWEEN 1 AND 2048",
            name="ck_payments_webhook_url_length",
        ),
        Index(
            "ix_payments_expired_processing_lease",
            "processing_lease_until",
            postgresql_where=text(
                "status = 'pending' "
                "AND processing_exhausted_at IS NULL "
                "AND processing_lease_until IS NOT NULL"
            ),
        ),
        Index(
            "ix_payments_expired_webhook_lease",
            "webhook_lease_until",
            postgresql_where=text(
                "webhook_status = 'pending' AND webhook_lease_until IS NOT NULL"
            ),
        ),
        Index(
            "ix_payments_processing_recovery",
            "processing_next_attempt_at",
            "created_at",
            postgresql_where=text(
                "status = 'pending' "
                "AND processing_exhausted_at IS NULL "
                "AND processing_token IS NULL"
            ),
        ),
        Index(
            "ix_payments_webhook_recovery",
            "webhook_next_attempt_at",
            "processed_at",
            postgresql_where=text(
                "webhook_status = 'pending' AND webhook_token IS NULL"
            ),
        ),
    )

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    amount: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    description: Mapped[str] = mapped_column(String(1024), nullable=False)
    metadata_: Mapped[dict[str, object]] = mapped_column(
        "metadata",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    )
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(128), nullable=False)
    request_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    webhook_url: Mapped[str] = mapped_column(String(2048), nullable=False)
    correlation_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("clock_timestamp()"),
    )
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("clock_timestamp()"),
    )
    processing_token: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True))
    processing_lease_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    processing_attempts: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        server_default=text("0"),
    )
    processing_generation: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        server_default=text("0"),
    )
    processing_next_attempt_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    processing_exhausted_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    processing_last_error_code: Mapped[str | None] = mapped_column(String(128))
    webhook_status: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        server_default=text("'not_ready'"),
    )
    webhook_attempts: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        server_default=text("0"),
    )
    webhook_event_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True))
    webhook_delivered_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    webhook_token: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True))
    webhook_lease_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    webhook_generation: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        server_default=text("0"),
    )
    webhook_next_attempt_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    webhook_last_error_code: Mapped[str | None] = mapped_column(String(128))


class OutboxModel(Base):
    """Строка таблицы outbox"""

    __tablename__ = "outbox"
    __table_args__ = (
        UniqueConstraint("deduplication_key", name="uq_outbox_deduplication_key"),
        CheckConstraint("event_version > 0", name="ck_outbox_event_version"),
        CheckConstraint("publish_attempts >= 0", name="ck_outbox_publish_attempts"),
        CheckConstraint(
            "(claim_token IS NULL) = (claim_until IS NULL)",
            name="ck_outbox_claim_pair",
        ),
        CheckConstraint(
            "published_at IS NULL OR (claim_token IS NULL AND claim_until IS NULL)",
            name="ck_outbox_published_clears_claim",
        ),
        Index(
            "ix_outbox_unpublished_available",
            "available_at",
            "created_at",
            "id",
            postgresql_where=text("published_at IS NULL"),
        ),
        Index("ix_outbox_aggregate_id", "aggregate_id"),
    )

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    aggregate_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    event_type: Mapped[str] = mapped_column(String(128), nullable=False)
    event_version: Mapped[int] = mapped_column(Integer, nullable=False)
    payload: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False)
    routing_key: Mapped[str] = mapped_column(String(128), nullable=False)
    correlation_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    deduplication_key: Mapped[str] = mapped_column(String(255), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("clock_timestamp()"),
    )
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("clock_timestamp()"),
    )
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    publish_attempts: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        server_default=text("0"),
    )
    last_error: Mapped[str | None] = mapped_column(Text)
    claim_token: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True))
    claim_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
