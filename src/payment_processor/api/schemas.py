"""Транспортные схемы API, точный разбор Decimal и лимиты запроса"""

import json
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

from payment_processor.domain.entities import validate_amount
from payment_processor.domain.enums import Currency, PaymentStatus, WebhookStatus
from payment_processor.domain.errors import InvalidPayment

MAX_REQUEST_BODY_BYTES = 64 * 1024
MAX_METADATA_BYTES = 16 * 1024
MAX_DESCRIPTION_LENGTH = 1024
MAX_WEBHOOK_URL_LENGTH = 2048
IDEMPOTENCY_KEY_MIN_LENGTH = 1
IDEMPOTENCY_KEY_MAX_LENGTH = 128


class CreatePaymentRequest(BaseModel):
    """Тело запроса создания платежа"""

    model_config = ConfigDict(extra="forbid")

    amount: Decimal
    currency: Currency
    description: str = Field(min_length=1, max_length=MAX_DESCRIPTION_LENGTH)
    metadata: dict[str, Any] = Field(default_factory=dict)
    webhook_url: str = Field(min_length=1, max_length=MAX_WEBHOOK_URL_LENGTH)

    @field_validator("amount", mode="before")
    @classmethod
    def parse_amount(cls, value: object) -> Decimal:
        """Разбирает сумму без промежуточного float"""
        return parse_amount(value)

    @field_validator("currency", mode="before")
    @classmethod
    def parse_currency_code(cls, value: object) -> object:
        """Отклоняет нестроковые коды валют"""
        if not isinstance(value, str):
            raise ValueError("currency must be a string")
        return value

    @field_validator("description")
    @classmethod
    def validate_description(cls, value: str) -> str:
        """Проверяет описание как полученную строку без trim"""
        if not (1 <= len(value) <= MAX_DESCRIPTION_LENGTH):
            raise ValueError("description length is invalid")
        return value

    @field_validator("metadata", mode="before")
    @classmethod
    def validate_metadata(cls, value: object) -> dict[str, Any]:
        """Проверяет, что metadata является JSON-объектом допустимого размера"""
        if value is None:
            return {}
        if not isinstance(value, dict):
            raise ValueError("metadata must be a JSON object")
        _ensure_json_object(value)
        encoded = json.dumps(
            value,
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
        if len(encoded) > MAX_METADATA_BYTES:
            raise ValueError("metadata exceeds 16 KiB")
        return value


class CreatePaymentResponse(BaseModel):
    """Успешный ответ создания платежа"""

    payment_id: UUID
    status: PaymentStatus
    created_at: str


class GetPaymentResponse(BaseModel):
    """Публичный ответ чтения платежа"""

    payment_id: UUID
    amount: str
    currency: Currency
    description: str
    metadata: dict[str, Any]
    status: PaymentStatus
    webhook_url: str
    webhook_status: WebhookStatus
    created_at: str
    processed_at: str | None


class HealthResponse(BaseModel):
    """Компактный ответ проверки работоспособности"""

    status: str


def parse_amount(value: object) -> Decimal:
    """Преобразует JSON string, int или Decimal в валидную сумму

    Args:
        value: Исходное значение amount

    Returns:
        Сумма с двумя дробными разрядами

    Raises:
        ValueError: Если сумма недопустима
    """
    if isinstance(value, (bool, float)):
        raise ValueError("Amount must not use float")
    if isinstance(value, int):
        amount = Decimal(value)
    elif isinstance(value, Decimal):
        if "E" in str(value).upper():
            raise ValueError("Exponential amount notation is not allowed")
        amount = value
    elif isinstance(value, str):
        if not value or any(char in value for char in "eE") or value.strip() != value:
            raise ValueError("Amount string is invalid")
        try:
            amount = Decimal(value)
        except InvalidOperation as exc:
            raise ValueError("Amount is not a decimal") from exc
    else:
        raise ValueError("Amount must be a decimal string or number")

    try:
        return validate_amount(amount)
    except InvalidPayment as exc:
        raise ValueError(str(exc)) from exc


def parse_request_json(raw: bytes) -> dict[str, Any]:
    """Разбирает JSON тела запроса, сохраняя точное представление чисел amount

    Args:
        raw: Сырые байты тела

    Returns:
        JSON-объект запроса

    Raises:
        ValueError: Если тело не является JSON-объектом
    """
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError("Request body must be UTF-8 JSON") from exc

    try:
        precise = json.loads(
            text,
            parse_float=Decimal,
            parse_constant=_reject_json_constant,
        )
        standard = json.loads(text, parse_constant=_reject_json_constant)
    except json.JSONDecodeError as exc:
        raise ValueError("Request body must be valid JSON") from exc
    except ValueError as exc:
        raise ValueError("Request body must be valid JSON") from exc

    if not isinstance(precise, dict) or not isinstance(standard, dict):
        raise ValueError("Request body must be a JSON object")

    if "amount" in precise:
        standard["amount"] = precise["amount"]
    return standard


def format_amount(amount: Decimal) -> str:
    """Форматирует сумму как строку с двумя дробными разрядами"""
    return format(validate_amount(amount), "f")


def format_datetime(value: datetime) -> str:
    """Форматирует timestamp как UTC ISO 8601 с суффиксом Z"""
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def is_valid_idempotency_key(value: str) -> bool:
    """Проверяет длину и алфавит Idempotency-Key"""
    if not (IDEMPOTENCY_KEY_MIN_LENGTH <= len(value) <= IDEMPOTENCY_KEY_MAX_LENGTH):
        return False
    return all(0x21 <= ord(char) <= 0x7E for char in value)


def _reject_json_constant(value: str) -> None:
    """Отклоняет NaN и Infinity в JSON"""
    raise ValueError(f"Invalid JSON constant: {value}")


def _ensure_json_object(value: dict[Any, Any]) -> None:
    """Проверяет, что ключи metadata являются строками"""
    for key, item in value.items():
        if not isinstance(key, str):
            raise ValueError("metadata keys must be strings")
        _ensure_json_value(item)


def _ensure_json_value(value: object) -> None:
    """Проверяет допустимые JSON-типы внутри metadata"""
    if value is None or isinstance(value, (str, bool, int)):
        return
    if isinstance(value, float):
        if value != value or value in {float("inf"), float("-inf")}:
            raise ValueError("metadata must not contain non-finite numbers")
        return
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("metadata must not contain non-finite numbers")
        return
    if isinstance(value, list):
        for item in value:
            _ensure_json_value(item)
        return
    if isinstance(value, dict):
        _ensure_json_object(value)
        return
    raise ValueError("metadata contains an unsupported value")
