"""Асинхронный HTTP-адаптер webhook с контролируемым транспортом"""

import asyncio
import ssl

import httpcore
import httpx

from payment_processor.application.contracts import WebhookHttpResult
from payment_processor.core.config import Settings
from payment_processor.domain.policies import (
    ERROR_FORBIDDEN_WEBHOOK_DESTINATION,
    ERROR_WEBHOOK_NETWORK,
    ERROR_WEBHOOK_TIMEOUT,
    classify_webhook_http_status,
    webhook_http_error_code,
)
from payment_processor.infrastructure.webhook.network_policy import (
    DnsResolver,
    ForbiddenWebhookDestination,
    InvalidWebhookUrl,
    SystemDnsResolver,
    destination_port,
    resolve_approved_addresses,
    validate_webhook_url,
)
from payment_processor.infrastructure.webhook.transport import PinnedNetworkBackend

_POOL_LIMITS = httpx.Limits(max_connections=20, max_keepalive_connections=10)


class WebhookAsyncTransport(httpx.AsyncHTTPTransport):
    """HTTPX transport без proxy и с pinned network backend"""

    def __init__(self, network_backend: httpcore.AsyncNetworkBackend) -> None:
        super().__init__(
            verify=True,
            trust_env=False,
            proxy=None,
            limits=_POOL_LIMITS,
            retries=0,
        )
        self._pool._network_backend = network_backend


class WebhookHttpClient:
    """Доставляет webhook POST с deadline, лимитом тела и классификацией ответа"""

    def __init__(
        self,
        settings: Settings,
        *,
        resolver: DnsResolver | None = None,
        network_backend: httpcore.AsyncNetworkBackend | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._settings = settings
        self._resolver = resolver or SystemDnsResolver()
        self._allowlist_enabled = settings.is_test_profile
        self._allowed_hosts = settings.allowed_webhook_hosts
        self._pinned_backend = PinnedNetworkBackend(
            self._resolver,
            allowed_hosts=self._allowed_hosts,
            allowlist_enabled=self._allowlist_enabled,
            inner=network_backend,
        )
        timeout = httpx.Timeout(
            settings.webhook_timeout,
            connect=settings.webhook_connect_timeout,
            read=settings.webhook_read_timeout,
        )
        self._client = httpx.AsyncClient(
            transport=transport or WebhookAsyncTransport(self._pinned_backend),
            timeout=timeout,
            follow_redirects=False,
            trust_env=False,
            verify=True,
            proxy=None,
        )

    @property
    def follow_redirects(self) -> bool:
        """Показывает, что автоматические redirects выключены"""
        return self._client.follow_redirects

    @property
    def trust_env(self) -> bool:
        """Показывает, что proxy и TLS из окружения не используются"""
        return self._client.trust_env

    @property
    def tls_verification_enabled(self) -> bool:
        """Показывает, что TLS verification не отключена"""
        transport = self._client._transport
        if isinstance(transport, WebhookAsyncTransport):
            ssl_context = transport._pool._ssl_context
            return (
                ssl_context is not None
                and ssl_context.verify_mode != ssl.CERT_NONE
                and ssl_context.check_hostname
            )
        return True

    async def send(
        self,
        url: str,
        *,
        headers: dict[str, str],
        body: bytes,
    ) -> WebhookHttpResult:
        """Проверяет назначение и выполняет ограниченный HTTP POST

        Args:
            url: Webhook URL платежа
            headers: Обязательные заголовки уведомления
            body: Стабильные байты payload

        Returns:
            Успех 2xx либо стабильный код ошибки
        """
        try:
            async with asyncio.timeout(self._settings.webhook_timeout):
                status_code = await self._send(url, headers=headers, body=body)
        except (InvalidWebhookUrl, ForbiddenWebhookDestination):
            return WebhookHttpResult(
                delivered=False,
                error_code=ERROR_FORBIDDEN_WEBHOOK_DESTINATION,
            )
        except (TimeoutError, httpx.TimeoutException):
            return WebhookHttpResult(
                delivered=False,
                error_code=ERROR_WEBHOOK_TIMEOUT,
            )
        except httpx.HTTPError:
            return WebhookHttpResult(
                delivered=False,
                error_code=ERROR_WEBHOOK_NETWORK,
            )

        category = classify_webhook_http_status(status_code)
        if category is None:
            return WebhookHttpResult(delivered=True, status_code=status_code)
        return WebhookHttpResult(
            delivered=False,
            error_code=webhook_http_error_code(status_code),
            status_code=status_code,
        )

    async def _send(self, url: str, *, headers: dict[str, str], body: bytes) -> int:
        allow_http = self._settings.webhook_allow_http
        validate_webhook_url(
            url,
            allow_http=allow_http,
            allowed_hosts=self._allowed_hosts,
            allowlist_enabled=self._allowlist_enabled,
        )
        _, hostname, _ = destination_port(url, allow_http=allow_http)
        await resolve_approved_addresses(
            hostname,
            resolver=self._resolver,
            allowed_hosts=self._allowed_hosts,
            allowlist_enabled=self._allowlist_enabled,
        )
        async with self._client.stream(
            "POST", url, headers=headers, content=body
        ) as response:
            return response.status_code

    async def aclose(self) -> None:
        """Закрывает HTTP connection pool"""
        await self._client.aclose()
