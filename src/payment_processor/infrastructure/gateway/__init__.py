"""Эмулятор платежного шлюза"""

from payment_processor.infrastructure.gateway.adapter import EmulatedPaymentGateway
from payment_processor.infrastructure.gateway.emulator import (
    GatewayConfigurationError,
    GatewayEmulator,
    GatewayResult,
)

__all__ = [
    "EmulatedPaymentGateway",
    "GatewayConfigurationError",
    "GatewayEmulator",
    "GatewayResult",
]
