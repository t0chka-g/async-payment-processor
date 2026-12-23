import ipaddress

import httpcore
import pytest

from payment_processor.infrastructure.webhook.network_policy import (
    ForbiddenWebhookDestination,
    InvalidWebhookUrl,
    destination_port,
    is_forbidden_ip,
    resolve_approved_addresses,
    validate_webhook_url,
)
from payment_processor.infrastructure.webhook.transport import PinnedNetworkBackend

pytestmark = pytest.mark.unit


class ScriptedResolver:
    """Возвращает заранее заданные DNS-ответы без реальной сети"""

    def __init__(self, answers: dict[str, tuple[str, ...]]) -> None:
        self.answers = answers
        self.calls: list[str] = []

    async def resolve(self, hostname: str) -> tuple[str, ...]:
        self.calls.append(hostname)
        return self.answers[hostname]


class RecordingBackend(httpcore.AsyncNetworkBackend):
    """Фиксирует фактический адрес TCP-подключения"""

    def __init__(self) -> None:
        self.hosts: list[str] = []

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: object = None,
    ) -> httpcore.AsyncNetworkStream:
        self.hosts.append(host)
        return RecordingStream()

    async def sleep(self, seconds: float) -> None:
        return None


class RecordingStream(httpcore.AsyncNetworkStream):
    """Фиксирует TLS hostname и не открывает реальное соединение"""

    def __init__(self) -> None:
        self.server_hostname: str | None = None

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        return b""

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        return None

    async def aclose(self) -> None:
        return None

    async def start_tls(
        self,
        ssl_context: object,
        server_hostname: str | None = None,
        timeout: float | None = None,
    ) -> httpcore.AsyncNetworkStream:
        self.server_hostname = server_hostname
        return self

    def get_extra_info(self, info: str) -> object:
        return None


@pytest.mark.parametrize(
    ("address", "forbidden"),
    [
        ("8.8.8.8", False),
        ("1.1.1.1", False),
        ("127.0.0.1", True),
        ("10.0.0.8", True),
        ("192.168.1.10", True),
        ("169.254.169.254", True),
        ("0.0.0.0", True),
        ("::1", True),
        ("fc00::1", True),
        ("fe80::1", True),
        ("::ffff:127.0.0.1", True),
        ("2001:4860:4860::8888", False),
    ],
)
def test_address_classification(address: str, forbidden: bool) -> None:
    assert is_forbidden_ip(ipaddress.ip_address(address)) is forbidden


def test_default_ports_are_applied() -> None:
    scheme, hostname, port = destination_port(
        "https://merchant.example/hooks",
        allow_http=False,
    )
    assert scheme == "https"
    assert hostname == "merchant.example"
    assert port == 443
    _scheme, _hostname, http_port = destination_port(
        "http://merchant.example/hooks",
        allow_http=True,
    )
    assert http_port == 80


def test_explicit_port_is_preserved() -> None:
    _scheme, _hostname, port = destination_port(
        "https://merchant.example:8443/hooks",
        allow_http=False,
    )
    assert port == 8443


async def test_resolver_rejects_any_forbidden_address() -> None:
    resolver = ScriptedResolver({"merchant.example": ("8.8.8.8", "127.0.0.1")})
    with pytest.raises(ForbiddenWebhookDestination):
        await resolve_approved_addresses(
            "merchant.example",
            resolver=resolver,
            allowed_hosts=frozenset(),
            allowlist_enabled=False,
        )


async def test_allowlist_is_ignored_when_disabled() -> None:
    resolver = ScriptedResolver({"localhost": ("127.0.0.1",)})
    with pytest.raises(ForbiddenWebhookDestination):
        await resolve_approved_addresses(
            "localhost",
            resolver=resolver,
            allowed_hosts=frozenset({"localhost"}),
            allowlist_enabled=False,
        )


async def test_test_allowlist_permits_local_destination() -> None:
    resolver = ScriptedResolver({"localhost": ("127.0.0.1",)})
    approved = await resolve_approved_addresses(
        "localhost",
        resolver=resolver,
        allowed_hosts=frozenset({"localhost"}),
        allowlist_enabled=True,
    )
    assert approved == ("127.0.0.1",)


async def test_pinned_backend_connects_to_approved_address() -> None:
    resolver = ScriptedResolver({"merchant.example": ("8.8.8.8",)})
    inner = RecordingBackend()
    backend = PinnedNetworkBackend(
        resolver,
        allowed_hosts=frozenset(),
        allowlist_enabled=False,
        inner=inner,
    )
    stream = await backend.connect_tcp("merchant.example", 443)
    tls_stream = await stream.start_tls(object(), server_hostname="merchant.example")

    assert inner.hosts == ["8.8.8.8"]
    assert backend.last_connect_host == "8.8.8.8"
    assert isinstance(tls_stream, RecordingStream)
    assert tls_stream.server_hostname == "merchant.example"


async def test_pinned_backend_does_not_connect_after_forbidden_resolution() -> None:
    resolver = ScriptedResolver({"merchant.example": ("10.0.0.8",)})
    inner = RecordingBackend()
    backend = PinnedNetworkBackend(
        resolver,
        allowed_hosts=frozenset(),
        allowlist_enabled=False,
        inner=inner,
    )
    with pytest.raises(ForbiddenWebhookDestination):
        await backend.connect_tcp("merchant.example", 443)
    assert inner.hosts == []


async def test_pinned_backend_revalidates_on_each_connect() -> None:
    resolver = ScriptedResolver({"merchant.example": ("8.8.8.8",)})
    inner = RecordingBackend()
    backend = PinnedNetworkBackend(
        resolver,
        allowed_hosts=frozenset(),
        allowlist_enabled=False,
        inner=inner,
    )
    await backend.connect_tcp("merchant.example", 443)
    resolver.answers["merchant.example"] = ("127.0.0.1",)
    with pytest.raises(ForbiddenWebhookDestination):
        await backend.connect_tcp("merchant.example", 443)
    assert inner.hosts == ["8.8.8.8"]


def test_structural_policy_still_rejects_credentials() -> None:
    with pytest.raises(InvalidWebhookUrl):
        validate_webhook_url(
            "https://user:pass@merchant.example/hooks",
            allow_http=False,
            allowed_hosts=frozenset(),
            allowlist_enabled=False,
        )
