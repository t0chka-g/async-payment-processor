"""Адаптер эмулятора шлюза к прикладному порту PaymentGateway"""

from uuid import UUID

from payment_processor.domain.enums import PaymentStatus
from payment_processor.infrastructure.gateway.emulator import GatewayEmulator


class EmulatedPaymentGateway:
    """Возвращает терминальный статус эмулятора без инфраструктурного результата"""

    def __init__(self, emulator: GatewayEmulator) -> None:
        self._emulator = emulator

    async def process(self, payment_id: UUID) -> PaymentStatus:
        """Вызывает эмулятор и возвращает succeeded или failed"""
        result = await self._emulator.process(payment_id)
        return result.status
