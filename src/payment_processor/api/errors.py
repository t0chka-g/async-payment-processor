"""Problem Details ответы и защита от раскрытия внутренних исключений"""

from typing import Any
from uuid import UUID, uuid4

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from payment_processor.application.get_payment import PaymentNotFound
from payment_processor.domain.errors import IdempotencyConflict, InvalidPayment

PROBLEM_JSON = "application/problem+json"


class ApiError(Exception):
    """Ошибка API с устойчивым Problem Details контрактом"""

    def __init__(
        self,
        *,
        status: int,
        type_: str,
        title: str,
        detail: str,
    ) -> None:
        super().__init__(detail)
        self.status = status
        self.type = type_
        self.title = title
        self.detail = detail


class UnauthorizedError(ApiError):
    """Отсутствующий или неверный API-ключ"""

    def __init__(self) -> None:
        super().__init__(
            status=401,
            type_="urn:problem:unauthorized",
            title="Unauthorized",
            detail="Missing or invalid API key.",
        )


class BadRequestError(ApiError):
    """Некорректный заголовок или иной клиентский запрос с кодом 400"""

    def __init__(self, detail: str) -> None:
        super().__init__(
            status=400,
            type_="urn:problem:bad-request",
            title="Bad request",
            detail=detail,
        )


class PayloadTooLargeError(ApiError):
    """Тело запроса превышает допустимый размер"""

    def __init__(self) -> None:
        super().__init__(
            status=413,
            type_="urn:problem:payload-too-large",
            title="Payload too large",
            detail="Request body exceeds 64 KiB.",
        )


class UnsupportedMediaTypeError(ApiError):
    """Content-Type не является application/json"""

    def __init__(self) -> None:
        super().__init__(
            status=415,
            type_="urn:problem:unsupported-media-type",
            title="Unsupported media type",
            detail="Content-Type must be application/json.",
        )


class ValidationFailedError(ApiError):
    """Ошибка валидации входных данных"""

    def __init__(self, detail: str = "Request validation failed.") -> None:
        super().__init__(
            status=422,
            type_="urn:problem:validation-error",
            title="Validation error",
            detail=detail,
        )


class DatabaseUnavailableError(ApiError):
    """PostgreSQL недоступна для обязательной операции"""

    def __init__(self) -> None:
        super().__init__(
            status=503,
            type_="urn:problem:database-unavailable",
            title="Database unavailable",
            detail="The required database is unavailable.",
        )


def problem_response(
    request: Request,
    *,
    status: int,
    type_: str,
    title: str,
    detail: str,
) -> JSONResponse:
    """Собирает RFC 9457 ответ без внутренних сведений"""
    payload = {
        "type": type_,
        "title": title,
        "status": status,
        "detail": detail,
        "instance": request.url.path,
        "correlation_id": _correlation_id(request),
    }
    return JSONResponse(
        status_code=status,
        content=payload,
        media_type=PROBLEM_JSON,
    )


def register_exception_handlers(app: FastAPI) -> None:
    """Регистрирует централизованные обработчики ошибок API"""

    @app.exception_handler(ApiError)
    async def handle_api_error(request: Request, exc: ApiError) -> JSONResponse:
        return problem_response(
            request,
            status=exc.status,
            type_=exc.type,
            title=exc.title,
            detail=exc.detail,
        )

    @app.exception_handler(IdempotencyConflict)
    async def handle_idempotency_conflict(
        request: Request,
        exc: IdempotencyConflict,
    ) -> JSONResponse:
        del exc
        return problem_response(
            request,
            status=409,
            type_="urn:problem:idempotency-conflict",
            title="Idempotency conflict",
            detail="The idempotency key was already used with a different payload.",
        )

    @app.exception_handler(PaymentNotFound)
    async def handle_payment_not_found(
        request: Request,
        exc: PaymentNotFound,
    ) -> JSONResponse:
        del exc
        return problem_response(
            request,
            status=404,
            type_="urn:problem:payment-not-found",
            title="Payment not found",
            detail="Payment was not found.",
        )

    @app.exception_handler(InvalidPayment)
    async def handle_invalid_payment(
        request: Request,
        exc: InvalidPayment,
    ) -> JSONResponse:
        del exc
        return problem_response(
            request,
            status=422,
            type_="urn:problem:validation-error",
            title="Validation error",
            detail="Request validation failed.",
        )

    @app.exception_handler(RequestValidationError)
    async def handle_request_validation(
        request: Request,
        exc: RequestValidationError,
    ) -> JSONResponse:
        del exc
        return problem_response(
            request,
            status=422,
            type_="urn:problem:validation-error",
            title="Validation error",
            detail="Request validation failed.",
        )

    @app.exception_handler(StarletteHTTPException)
    async def handle_http_exception(
        request: Request,
        exc: StarletteHTTPException,
    ) -> JSONResponse:
        mapping = {
            400: ("urn:problem:bad-request", "Bad request", "Bad request."),
            401: (
                "urn:problem:unauthorized",
                "Unauthorized",
                "Missing or invalid API key.",
            ),
            404: ("urn:problem:not-found", "Not found", "Resource was not found."),
            405: (
                "urn:problem:method-not-allowed",
                "Method not allowed",
                "Method not allowed.",
            ),
        }
        type_, title, detail = mapping.get(
            exc.status_code,
            ("urn:problem:http-error", "HTTP error", "Request failed."),
        )
        return problem_response(
            request,
            status=exc.status_code,
            type_=type_,
            title=title,
            detail=detail,
        )

    @app.exception_handler(Exception)
    async def handle_unexpected(request: Request, exc: Exception) -> JSONResponse:
        del exc
        request.app.state.logger.exception("Unhandled API error")
        return problem_response(
            request,
            status=500,
            type_="urn:problem:internal-error",
            title="Internal server error",
            detail="An unexpected error occurred.",
        )


def _correlation_id(request: Request) -> str:
    """Возвращает correlation ID запроса или создает новый"""
    value = getattr(request.state, "correlation_id", None)
    if isinstance(value, str) and value:
        return value
    generated = str(uuid4())
    request.state.correlation_id = generated
    return generated


def error_payload_example() -> dict[str, Any]:
    """Возвращает пример Problem Details для документации"""
    return {
        "type": "urn:problem:idempotency-conflict",
        "title": "Idempotency conflict",
        "status": 409,
        "detail": "The idempotency key was already used with a different payload.",
        "instance": "/api/v1/payments",
        "correlation_id": str(UUID("a1b82e10-7b6f-4d58-a893-ec718cc1207a")),
    }
