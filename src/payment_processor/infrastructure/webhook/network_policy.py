"""Структурная политика webhook URL и проверка литеральных IP"""

import ipaddress
from urllib.parse import urlsplit

MAX_WEBHOOK_URL_LENGTH = 2048


class InvalidWebhookUrl(ValueError):
    """Webhook URL нарушает структурную политику или литеральный IP запрещен"""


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

    hostname = parsed.hostname
    host_allowed = allowlist_enabled and hostname.lower() in allowed_hosts
    literal_ip = _parse_literal_ip(hostname)
    if literal_ip is not None and is_forbidden_ip(literal_ip) and not host_allowed:
        raise InvalidWebhookUrl("webhook_url points to a forbidden address")

    return url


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


def _parse_literal_ip(
    hostname: str,
) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    """Разбирает hostname как литеральный IP, если это возможно"""
    try:
        return ipaddress.ip_address(hostname)
    except ValueError:
        return None
