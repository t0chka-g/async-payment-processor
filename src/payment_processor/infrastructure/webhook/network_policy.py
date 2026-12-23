"""Структурная политика webhook URL, DNS-проверка и классификация адресов"""

import asyncio
import ipaddress
import socket
from collections.abc import Sequence
from typing import Protocol
from urllib.parse import SplitResult, urlsplit

MAX_WEBHOOK_URL_LENGTH = 2048
_DEFAULT_PORTS = {"http": 80, "https": 443}


class InvalidWebhookUrl(ValueError):
    """Webhook URL нарушает структурную политику или литеральный IP запрещен"""


class ForbiddenWebhookDestination(ValueError):
    """Назначение webhook запрещено политикой SSRF или DNS-проверкой"""


class DnsResolver(Protocol):
    """Контролируемое разрешение hostname во все адреса назначения"""

    async def resolve(self, hostname: str) -> Sequence[str]:
        """Возвращает IPv4 и IPv6 адреса hostname"""


class SystemDnsResolver:
    """Разрешает hostname через getaddrinfo текущего event loop"""

    async def resolve(self, hostname: str) -> tuple[str, ...]:
        """Возвращает уникальные адреса в порядке DNS-ответа"""
        loop = asyncio.get_running_loop()
        try:
            records = await loop.getaddrinfo(
                hostname,
                None,
                type=socket.SOCK_STREAM,
            )
        except socket.gaierror as exc:
            raise ForbiddenWebhookDestination(
                "webhook hostname did not resolve"
            ) from exc

        addresses: list[str] = []
        seen: set[str] = set()
        for record in records:
            sockaddr = record[4]
            if not sockaddr:
                continue
            address = sockaddr[0]
            if not isinstance(address, str) or address in seen:
                continue
            seen.add(address)
            addresses.append(address)
        if not addresses:
            raise ForbiddenWebhookDestination("webhook hostname did not resolve")
        return tuple(addresses)


def validate_webhook_url(
    url: str,
    *,
    allow_http: bool,
    allowed_hosts: frozenset[str],
    allowlist_enabled: bool,
) -> str:
    """Проверяет webhook URL при создании платежа

    Args:
        url: Исходная строка URL
        allow_http: Разрешена ли схема HTTP
        allowed_hosts: Allowlist хостов тестового профиля
        allowlist_enabled: Включен ли тестовый allowlist

    Returns:
        Исходный URL после успешной проверки

    Raises:
        InvalidWebhookUrl: Если URL недопустим
    """
    parsed = _parse_webhook_url(url, allow_http=allow_http)
    hostname = parsed.hostname
    if hostname is None:
        raise InvalidWebhookUrl("webhook_url must include a host")

    host_allowed = _host_is_allowlisted(hostname, allowed_hosts, allowlist_enabled)
    literal_ip = _parse_literal_ip(hostname)
    if literal_ip is not None and is_forbidden_ip(literal_ip) and not host_allowed:
        raise InvalidWebhookUrl("webhook_url points to a forbidden address")

    return url


def destination_port(url: str, *, allow_http: bool) -> tuple[str, str, int]:
    """Возвращает схему, hostname и порт назначения после структурной проверки

    Args:
        url: Webhook URL
        allow_http: Разрешена ли схема HTTP

    Returns:
        Схема, hostname и порт

    Raises:
        InvalidWebhookUrl: Если URL недопустим
    """
    parsed = _parse_webhook_url(url, allow_http=allow_http)
    hostname = parsed.hostname
    if hostname is None:
        raise InvalidWebhookUrl("webhook_url must include a host")
    scheme = parsed.scheme.lower()
    port = parsed.port if parsed.port is not None else _DEFAULT_PORTS[scheme]
    return scheme, hostname, port


async def resolve_approved_addresses(
    hostname: str,
    *,
    resolver: DnsResolver,
    allowed_hosts: frozenset[str],
    allowlist_enabled: bool,
) -> tuple[str, ...]:
    """Разрешает hostname и отклоняет назначение при любом запрещенном адресе

    Args:
        hostname: Host из webhook URL
        resolver: Контролируемый DNS resolver
        allowed_hosts: Allowlist хостов тестового профиля
        allowlist_enabled: Включен ли тестовый allowlist

    Returns:
        Проверенные адреса для pinned-подключения

    Raises:
        ForbiddenWebhookDestination: Если адрес или DNS-ответ недопустимы
    """
    host_allowed = _host_is_allowlisted(hostname, allowed_hosts, allowlist_enabled)
    literal_ip = _parse_literal_ip(hostname)
    if literal_ip is not None:
        candidates: Sequence[str] = (str(literal_ip),)
    else:
        candidates = await resolver.resolve(hostname)

    if not candidates:
        raise ForbiddenWebhookDestination("webhook hostname did not resolve")

    approved: list[str] = []
    seen: set[str] = set()
    for candidate in candidates:
        address = _parse_resolved_ip(candidate)
        normalized = str(address)
        if normalized in seen:
            continue
        seen.add(normalized)
        if is_forbidden_ip(address) and not host_allowed:
            raise ForbiddenWebhookDestination("webhook destination is forbidden")
        approved.append(normalized)

    if not approved:
        raise ForbiddenWebhookDestination("webhook hostname did not resolve")
    return tuple(approved)


def is_forbidden_ip(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Проверяет, относится ли адрес к запрещенному диапазону"""
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        return is_forbidden_ip(address.ipv4_mapped)
    return (
        address.is_private
        or address.is_loopback
        or address.is_link_local
        or address.is_multicast
        or address.is_reserved
        or address.is_unspecified
        or not address.is_global
    )


def _parse_webhook_url(url: str, *, allow_http: bool) -> SplitResult:
    """Разбирает URL и проверяет схему, credentials, fragment и порт"""
    if not isinstance(url, str):
        raise InvalidWebhookUrl("webhook_url must be a string")
    if not url or len(url) > MAX_WEBHOOK_URL_LENGTH:
        raise InvalidWebhookUrl("webhook_url length is invalid")
    if any(ord(char) < 0x20 or ord(char) == 0x7F for char in url):
        raise InvalidWebhookUrl("webhook_url contains control characters")

    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError as exc:
        raise InvalidWebhookUrl("webhook_url is malformed") from exc

    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"}:
        raise InvalidWebhookUrl("webhook_url scheme is not allowed")
    if scheme == "http" and not allow_http:
        raise InvalidWebhookUrl("HTTP webhook_url is not allowed")
    if parsed.username is not None or parsed.password is not None:
        raise InvalidWebhookUrl("webhook_url must not contain credentials")
    if parsed.fragment:
        raise InvalidWebhookUrl("webhook_url must not contain a fragment")
    if parsed.hostname is None or parsed.hostname == "":
        raise InvalidWebhookUrl("webhook_url must include a host")
    if port is not None and not (1 <= port <= 65535):
        raise InvalidWebhookUrl("webhook_url port is invalid")
    return parsed


def _host_is_allowlisted(
    hostname: str,
    allowed_hosts: frozenset[str],
    allowlist_enabled: bool,
) -> bool:
    """Проверяет тестовый allowlist без включения его вне тестового профиля"""
    return allowlist_enabled and hostname.lower() in allowed_hosts


def _parse_literal_ip(
    hostname: str,
) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    """Разбирает hostname как литеральный IP, если это возможно"""
    try:
        return ipaddress.ip_address(hostname)
    except ValueError:
        return None


def _parse_resolved_ip(
    value: str,
) -> ipaddress.IPv4Address | ipaddress.IPv6Address:
    """Разбирает DNS-адрес и отклоняет некорректные значения"""
    try:
        return ipaddress.ip_address(value)
    except ValueError as exc:
        raise ForbiddenWebhookDestination("webhook DNS answer is invalid") from exc
