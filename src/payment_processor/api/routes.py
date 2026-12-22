"""Бизнес-эндпоинты платежей и служебные проверки работоспособности"""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse
from pydantic import ValidationError
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError

from payment_processor.api.dependencies import (
    get_settings,
    require_api_key,
    require_idempotency_key,
)
from payment_processor.api.errors import (
    DatabaseUnavailableError,
    UnsupportedMediaTypeError,
    ValidationFailedError,
)
from payment_processor.api.schemas import (
    CreatePaymentRequest,
    CreatePaymentResponse,
    GetPaymentResponse,
    HealthResponse,
    format_amount,
    format_datetime,
    parse_request_json,
)
from payment_processor.application.contracts import CreatePaymentCommand
from payment_processor.application.create_payment import CreatePayment
from payment_processor.application.get_payment import GetPayment
from payment_processor.core.config import Settings
from payment_processor.infrastructure.webhook.network_policy import (
    InvalidWebhookUrl,
    validate_webhook_url,
)

router = APIRouter()
health_router = APIRouter()

_JSON_MEDIA_TYPES = {"application/json"}


@router.post(
    "/api/v1/payments",
    status_code=202,
    dependencies=[Depends(require_api_key)],
)
async def create_payment(
    request: Request,
    idempotency_key: Annotated[str, Depends(require_idempotency_key)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> CreatePaymentResponse:
    """Создает платеж или возвращает результат идемпотентного повтора"""
    _require_json_content_type(request)
    payload = await _read_json_object(request)
    try:
        body = CreatePaymentRequest.model_validate(payload)
        webhook_url = validate_webhook_url(
            body.webhook_url,
            allow_http=settings.webhook_allow_http,
            allowed_hosts=settings.allowed_webhook_hosts,
            allowlist_enabled=settings.is_test_profile,
        )
    except (ValidationError, InvalidWebhookUrl, ValueError) as exc:
        raise ValidationFailedError from exc

    use_case: CreatePayment = request.app.state.create_payment
    try:
        result = await use_case.execute(
            CreatePaymentCommand(
                amount=body.amount,
                currency=body.currency,
                description=body.description,
                metadata=dict(body.metadata),
                webhook_url=webhook_url,
                idempotency_key=idempotency_key,
                correlation_id=UUID(str(request.state.correlation_id)),
            )
        )
    except (OperationalError, InterfaceError, DBAPIError, OSError) as exc:
        raise DatabaseUnavailableError from exc

    return CreatePaymentResponse(
        payment_id=result.payment_id,
        status=result.status,
        created_at=format_datetime(result.created_at),
    )


@router.get(
    "/api/v1/payments/{payment_id}",
    dependencies=[Depends(require_api_key)],
)
async def get_payment(payment_id: UUID, request: Request) -> GetPaymentResponse:
    """Возвращает публичное состояние платежа"""
    use_case: GetPayment = request.app.state.get_payment
    try:
        payment = await use_case.execute(payment_id)
    except (OperationalError, InterfaceError, DBAPIError, OSError) as exc:
        raise DatabaseUnavailableError from exc

    return GetPaymentResponse(
        payment_id=payment.payment_id,
        amount=format_amount(payment.amount),
        currency=payment.currency,
        description=payment.description,
        metadata=payment.metadata,
        status=payment.status,
        webhook_url=payment.webhook_url,
        webhook_status=payment.webhook_status,
        created_at=format_datetime(payment.created_at),
        processed_at=(
            None
            if payment.processed_at is None
            else format_datetime(payment.processed_at)
        ),
    )


@health_router.get("/health/live")
async def liveness() -> HealthResponse:
    """Подтверждает, что процесс API жив"""
    return HealthResponse(status="live")


@health_router.get("/health/ready")
async def readiness(request: Request) -> JSONResponse:
    """Проверяет готовность API по доступности PostgreSQL"""
    resources = request.app.state.resources
    try:
        await resources.ping_database()
    except Exception:
        return JSONResponse(
            status_code=503,
            content=HealthResponse(status="not_ready").model_dump(),
        )
    return JSONResponse(
        status_code=200,
        content=HealthResponse(status="ready").model_dump(),
    )


def _require_json_content_type(request: Request) -> None:
    """Отклоняет запросы создания без application/json"""
    content_type = request.headers.get("content-type", "")
    media_type = content_type.split(";", 1)[0].strip().lower()
    if media_type not in _JSON_MEDIA_TYPES:
        raise UnsupportedMediaTypeError


async def _read_json_object(request: Request) -> dict[str, object]:
    """Читает и разбирает JSON-объект тела запроса"""
    raw = await request.body()
    try:
        payload = parse_request_json(raw)
    except ValueError as exc:
        raise ValidationFailedError from exc
    return payload
