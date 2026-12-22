"""Сценарий чтения публичного состояния платежа"""

from uuid import UUID

from payment_processor.application.contracts import PublicPayment
from payment_processor.application.ports import PaymentReaderFactory
from payment_processor.domain.entities import Payment


class PaymentNotFound(Exception):
    """Платеж с указанным идентификатором отсутствует"""


class GetPayment:
    """Возвращает публичное представление платежа"""

    def __init__(self, reader_factory: PaymentReaderFactory) -> None:
        self._reader_factory = reader_factory

    async def execute(self, payment_id: UUID) -> PublicPayment:
        """Читает платеж и исключает внутренние поля исполнения

        Args:
            payment_id: Идентификатор платежа

        Returns:
            Публичная модель платежа

        Raises:
            PaymentNotFound: Если платеж отсутствует
        """
        async with self._reader_factory() as reader:
            payment = await reader.get_by_id(payment_id)
        if payment is None:
            raise PaymentNotFound
        return _to_public(payment)


def _to_public(payment: Payment) -> PublicPayment:
    """Отбирает поля, разрешенные публичным контрактом"""
    return PublicPayment(
        payment_id=payment.id,
        amount=payment.amount,
        currency=payment.currency,
        description=payment.description,
        metadata=dict(payment.metadata),
        status=payment.status,
        webhook_url=payment.webhook_url,
        webhook_status=payment.webhook_status,
        created_at=payment.created_at,
        processed_at=payment.processed_at,
    )
