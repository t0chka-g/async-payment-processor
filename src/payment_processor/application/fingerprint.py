"""Канонизация payload и SHA-256 fingerprint запроса создания платежа"""

import hashlib
import json
from decimal import Decimal
from urllib.parse import urlsplit, urlunsplit

from payment_processor.domain.entities import validate_amount
from payment_processor.domain.enums import Currency

_DEFAULT_PORTS = {"http": 80, "https": 443}


def compute_request_fingerprint(
    *,
    amount: Decimal,
    currency: Currency,
    description: str,
    metadata: dict[str, object],
    webhook_url: str,
) -> str:
    """Возвращает lowercase hex SHA-256 канонического payload

    Args:
        amount: Валидированная сумма
        currency: Валидированная валюта
        description: Валидированное описание
        metadata: Metadata после подстановки пустого объекта
        webhook_url: Валидированный URL webhook

    Returns:
        64-символьный fingerprint
    """
    canonical = canonical_request_payload(
        amount=amount,
        currency=currency,
        description=description,
        metadata=metadata,
        webhook_url=webhook_url,
    )
    return hashlib.sha256(canonical).hexdigest()


def canonical_request_payload(
    *,
    amount: Decimal,
    currency: Currency,
    description: str,
    metadata: dict[str, object],
    webhook_url: str,
) -> bytes:
    """Строит компактные UTF-8 байты канонического JSON payload"""
    payload = {
        "amount": format(validate_amount(amount), "f"),
        "currency": currency.value,
        "description": description,
        "metadata": canonicalize_metadata(metadata),
        "webhook_url": normalize_webhook_url(webhook_url),
    }
    serialized = json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return serialized.encode("utf-8")


def canonicalize_metadata(value: object) -> object:
    """Сортирует ключи объектов и сохраняет порядок массивов"""
    if isinstance(value, dict):
        return {
            str(key): canonicalize_metadata(item)
            for key, item in sorted(value.items(), key=lambda pair: str(pair[0]))
        }
    if isinstance(value, list):
        return [canonicalize_metadata(item) for item in value]
    return value


def normalize_webhook_url(url: str) -> str:
    """Нормализует схему, host и порт по умолчанию, сохраняя path и query"""
    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    hostname = parsed.hostname
    if hostname is None:
        raise ValueError("webhook_url must include a host")

    host = hostname.lower()
    if ":" in host:
        host = f"[{host}]"

    port = parsed.port
    default_port = _DEFAULT_PORTS.get(scheme)
    netloc = host if port is None or port == default_port else f"{host}:{port}"

    return urlunsplit((scheme, netloc, parsed.path, parsed.query, ""))
