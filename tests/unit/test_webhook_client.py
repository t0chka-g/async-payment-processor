import asyncio
from collections.abc import AsyncIterator

import httpx
import pytest
from tests.helpers.api import build_api_settings

from payment_processor.core.config import Settings
from payment_processor.domain.policies import (
    ERROR_FORBIDDEN_WEBHOOK_DESTINATION,
    ERROR_WEBHOOK_HTTP_3XX,
    ERROR_WEBHOOK_HTTP_4XX,
    ERROR_WEBHOOK_TIMEOUT,
)
from payment_processor.infrastructure.webhook.client import WebhookHttpClient
from payment_processor.infrastructure.webhook.network_policy import DnsResolver

pytestmark = pytest.mark.unit


class PublicResolver:
    """Всегда возвращает публичный адрес без реального DNS"""

    async def resolve(self, hostname: str) -> tuple[str, ...]:
        return ("8.8.8.8",)


class PrivateResolver:
    """Возвращает loopback-адрес для проверки запрета назначения"""

    async def resolve(self, hostname: str) -> tuple[str, ...]:
        return ("127.0.0.1",)


def _settings(**overrides: object) -> Settings:
    return build_api_settings(
        "postgresql+asyncpg://payments:payments@localhost:5432/payments",
        webhook_allow_http=False,
        **overrides,
    )


def _client(handler: httpx.MockTransport, resolver: DnsResolver) -> WebhookHttpClient:
    return WebhookHttpClient(
        _settings(),
        resolver=resolver,
        transport=handler,
    )


async def test_client_disables_redirects_and_environment_proxy() -> None:
    client = WebhookHttpClient(_settings(), resolver=PublicResolver())
    try:
        assert client.follow_redirects is False
        assert client.trust_env is False
        assert client.tls_verification_enabled is True
    finally:
        await client.aclose()


async def test_success_response_is_delivered() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["X-Event-ID"] == "event-1"
        return httpx.Response(204)

    client = _client(httpx.MockTransport(handler), PublicResolver())
    try:
        result = await client.send(
            "https://merchant.example/hooks",
            headers={"X-Event-ID": "event-1"},
            body=b"{}",
        )
    finally:
        await client.aclose()
    assert result.delivered is True
    assert result.status_code == 204


async def test_redirect_is_not_followed_and_is_permanent() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(302, headers={"Location": "https://evil.example/hooks"})

    client = _client(httpx.MockTransport(handler), PublicResolver())
    try:
        result = await client.send(
            "https://merchant.example/hooks",
            headers={},
            body=b"{}",
        )
    finally:
        await client.aclose()
    assert result.delivered is False
    assert result.error_code == ERROR_WEBHOOK_HTTP_3XX
    assert result.status_code == 302


async def test_forbidden_destination_does_not_send_request() -> None:
    calls = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["count"] += 1
        return httpx.Response(204)

    client = _client(httpx.MockTransport(handler), PrivateResolver())
    try:
        result = await client.send(
            "https://merchant.example/hooks",
            headers={},
            body=b"{}",
        )
    finally:
        await client.aclose()
    assert calls["count"] == 0
    assert result.delivered is False
    assert result.error_code == ERROR_FORBIDDEN_WEBHOOK_DESTINATION


async def test_response_body_is_not_consumed() -> None:
    class UnusedStream(httpx.AsyncByteStream):
        async def __aiter__(self) -> AsyncIterator[bytes]:
            pytest.fail("response body must not be read")
            yield b""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=UnusedStream())

    client = _client(httpx.MockTransport(handler), PublicResolver())
    try:
        result = await client.send(
            "https://merchant.example/hooks",
            headers={},
            body=b"{}",
        )
    finally:
        await client.aclose()
    assert result.delivered is True


async def test_operation_deadline_includes_dns() -> None:
    class WaitingResolver:
        async def resolve(self, hostname: str) -> tuple[str, ...]:
            await asyncio.Event().wait()
            return ()

    client = WebhookHttpClient(
        _settings(
            webhook_timeout=0.05,
            webhook_connect_timeout=0.05,
            webhook_read_timeout=0.05,
        ),
        resolver=WaitingResolver(),
    )
    try:
        async with asyncio.timeout(1):
            result = await client.send(
                "https://merchant.example/hooks", headers={}, body=b"{}"
            )
    finally:
        await client.aclose()
    assert result.error_code == ERROR_WEBHOOK_TIMEOUT


async def test_http_404_is_permanent() -> None:
    client = _client(
        httpx.MockTransport(lambda request: httpx.Response(404)),
        PublicResolver(),
    )
    try:
        result = await client.send(
            "https://merchant.example/hooks",
            headers={},
            body=b"{}",
        )
    finally:
        await client.aclose()
    assert result.error_code == ERROR_WEBHOOK_HTTP_4XX
