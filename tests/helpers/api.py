"""Настройки и заголовки для API-тестов"""

from payment_processor.core.config import Settings

TEST_API_KEY = "test-api-key-value"


def build_api_settings(database_url: str, **overrides: object) -> Settings:
    """Создает тестовые настройки API без чтения локального .env"""
    values: dict[str, object] = {
        "app_env": "test",
        "api_key": TEST_API_KEY,
        "database_url": database_url,
        "rabbitmq_url": "amqp://payments:payments@localhost:5672/",
        "gateway_seed": "test-seed",
        "webhook_allow_http": True,
    }
    values.update(overrides)
    return Settings(_env_file=None, **values)


def api_headers(
    *,
    api_key: str | None = TEST_API_KEY,
    idempotency_key: str | None = "order-1",
    correlation_id: str | None = None,
) -> dict[str, str]:
    """Собирает заголовки бизнес-запроса"""
    headers = {"Content-Type": "application/json"}
    if api_key is not None:
        headers["X-API-Key"] = api_key
    if idempotency_key is not None:
        headers["Idempotency-Key"] = idempotency_key
    if correlation_id is not None:
        headers["X-Correlation-ID"] = correlation_id
    return headers


def payment_payload(**overrides: object) -> dict[str, object]:
    """Возвращает валидное тело создания платежа"""
    payload: dict[str, object] = {
        "amount": "1500.00",
        "currency": "RUB",
        "description": "Order payment",
        "metadata": {"order_id": "ORD-1001"},
        "webhook_url": "https://merchant.example/hooks",
    }
    payload.update(overrides)
    return payload
