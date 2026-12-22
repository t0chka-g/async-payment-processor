"""Сборка FastAPI-приложения, middleware и жизненный цикл ресурсов"""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from payment_processor.api.dependencies import resolve_correlation_id
from payment_processor.api.errors import (
    PayloadTooLargeError,
    register_exception_handlers,
)
from payment_processor.api.routes import health_router, router
from payment_processor.api.schemas import MAX_REQUEST_BODY_BYTES
from payment_processor.application.create_payment import CreatePayment
from payment_processor.application.get_payment import GetPayment
from payment_processor.core.config import Settings, get_settings
from payment_processor.core.lifecycle import initialize_api_resources
from payment_processor.core.logging import bind_correlation_context
from payment_processor.infrastructure.persistence.uow import (
    SqlAlchemyPaymentReaderFactory,
    SqlAlchemyUnitOfWorkFactory,
)


class BodySizeLimitMiddleware:
    """Отклоняет тела запросов больше 64 KiB до прикладной обработки"""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        headers = _header_map(scope)
        content_length = headers.get("content-length")
        if content_length is not None:
            try:
                if int(content_length) > MAX_REQUEST_BODY_BYTES:
                    await _send_payload_too_large(scope, send)
                    return
            except ValueError:
                pass

        received = 0

        async def limited_receive() -> Message:
            nonlocal received
            message = await receive()
            if message["type"] == "http.request":
                received += len(message.get("body", b""))
                if received > MAX_REQUEST_BODY_BYTES:
                    raise PayloadTooLargeError
            return message

        try:
            await self.app(scope, limited_receive, send)
        except PayloadTooLargeError:
            await _send_payload_too_large(scope, send)


class CorrelationIdMiddleware:
    """Назначает correlation ID и прокидывает его в логи и ответ"""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        headers = _header_map(scope)
        correlation_id = str(resolve_correlation_id(headers.get("x-correlation-id")))
        state = scope.setdefault("state", {})
        if isinstance(state, dict):
            state["correlation_id"] = correlation_id

        async def send_with_correlation(message: Message) -> None:
            if message["type"] == "http.response.start":
                raw_headers = list(message.get("headers", []))
                raw_headers.append(
                    (b"x-correlation-id", correlation_id.encode("latin-1"))
                )
                message = {**message, "headers": raw_headers}
            await send(message)

        with bind_correlation_context(correlation_id=correlation_id):
            await self.app(scope, receive, send_with_correlation)


def create_app(
    settings: Settings | None = None,
    *,
    engine: AsyncEngine | None = None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
) -> FastAPI:
    """Создает FastAPI-приложение API-процесса"""
    resolved_settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        resources = initialize_api_resources(
            resolved_settings,
            engine=engine,
            session_factory=session_factory,
        )
        app.state.settings = resolved_settings
        app.state.resources = resources
        app.state.logger = logging.getLogger("payment_processor.api")
        app.state.create_payment = CreatePayment(
            SqlAlchemyUnitOfWorkFactory(resources.session_factory)
        )
        app.state.get_payment = GetPayment(
            SqlAlchemyPaymentReaderFactory(resources.session_factory)
        )
        try:
            yield
        finally:
            await resources.dispose()

    app = FastAPI(
        title="Async Payment Processor",
        lifespan=lifespan,
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )
    app.add_middleware(BodySizeLimitMiddleware)
    app.add_middleware(CorrelationIdMiddleware)
    register_exception_handlers(app)
    app.include_router(router)
    app.include_router(health_router)
    return app


def _header_map(scope: Scope) -> dict[str, str]:
    """Собирает заголовки ASGI в словарь с ключами в нижнем регистре"""
    return {
        key.decode("latin-1").lower(): value.decode("latin-1")
        for key, value in scope.get("headers", [])
    }


async def _send_payload_too_large(scope: Scope, send: Send) -> None:
    """Отправляет Problem Details 413 без вызова приложения"""
    headers = _header_map(scope)
    correlation_id = str(resolve_correlation_id(headers.get("x-correlation-id")))
    state = scope.get("state")
    if isinstance(state, dict):
        value = state.get("correlation_id")
        if isinstance(value, str) and value:
            correlation_id = value

    body = (
        "{"
        '"type":"urn:problem:payload-too-large",'
        '"title":"Payload too large",'
        '"status":413,'
        '"detail":"Request body exceeds 64 KiB.",'
        f'"instance":"{scope.get("path", "")}",'
        f'"correlation_id":"{correlation_id}"'
        "}"
    ).encode()
    await send(
        {
            "type": "http.response.start",
            "status": 413,
            "headers": [
                (b"content-type", b"application/problem+json"),
                (b"content-length", str(len(body)).encode("latin-1")),
            ],
        }
    )
    await send({"type": "http.response.body", "body": body})
