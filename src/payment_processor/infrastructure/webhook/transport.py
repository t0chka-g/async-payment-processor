"""Pinned network backend: соединение только с заранее проверенным адресом"""

from collections.abc import Iterable, Sequence

import httpcore

from payment_processor.infrastructure.webhook.network_policy import (
    DnsResolver,
    ForbiddenWebhookDestination,
    resolve_approved_addresses,
)

SOCKET_OPTION = (
    tuple[int, int, int]
    | tuple[int, int, bytes | bytearray]
    | tuple[int, int, None, int]
)


class PinnedNetworkBackend(httpcore.AsyncNetworkBackend):
    """Разрешает hostname, проверяет адреса и подключается только к ним"""

    def __init__(
        self,
        resolver: DnsResolver,
        *,
        allowed_hosts: frozenset[str],
        allowlist_enabled: bool,
        inner: httpcore.AsyncNetworkBackend | None = None,
    ) -> None:
        self._resolver = resolver
        self._allowed_hosts = allowed_hosts
        self._allowlist_enabled = allowlist_enabled
        self._inner = inner or httpcore.AnyIOBackend()
        self.last_connect_host: str | None = None
        self.last_approved_addresses: tuple[str, ...] = ()

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        """Подключается к проверенному IP, не передавая hostname внутреннему backend"""
        approved = await resolve_approved_addresses(
            host,
            resolver=self._resolver,
            allowed_hosts=self._allowed_hosts,
            allowlist_enabled=self._allowlist_enabled,
        )
        self.last_approved_addresses = approved
        last_error: Exception | None = None
        for address in approved:
            try:
                stream = await self._inner.connect_tcp(
                    address,
                    port,
                    timeout=timeout,
                    local_address=local_address,
                    socket_options=socket_options,
                )
            except Exception as exc:
                last_error = exc
                continue
            self.last_connect_host = address
            return stream
        if last_error is not None:
            raise last_error
        raise ForbiddenWebhookDestination("webhook destination is forbidden")

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: Iterable[SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        """Запрещает Unix-сокеты для webhook-транспорта"""
        raise ForbiddenWebhookDestination("unix sockets are not allowed")

    async def sleep(self, seconds: float) -> None:
        """Делегирует ожидание внутреннему backend"""
        await self._inner.sleep(seconds)


def approved_connect_hosts(addresses: Sequence[str]) -> tuple[str, ...]:
    """Возвращает адреса, к которым разрешено pinned-подключение"""
    return tuple(addresses)
