import asyncio
import json
import logging

import pytest

from payment_processor.core.config import Settings
from payment_processor.core.logging import (
    JsonFormatter,
    bind_correlation_context,
    collect_secret_values,
    configure_logging,
    get_correlation_context,
    redact_text,
    redact_value,
)

pytestmark = pytest.mark.unit


def _settings() -> Settings:
    return Settings(
        _env_file=None,
        app_env="local",
        api_key="local-dev-only-api-key",
        database_url="postgresql+asyncpg://payments:db-secret@localhost:5432/payments",
        rabbitmq_url="amqp://payments:mq-secret@localhost:5672/",
        gateway_seed="test-seed",
        service_name="payment-processor",
        log_level="INFO",
    )


def test_json_formatter_includes_required_fields() -> None:
    formatter = JsonFormatter(service="payment-processor")
    record = logging.LogRecord(
        name="test",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="payment.created",
        args=(),
        exc_info=None,
    )
    record.duration_ms = 12
    record.error_code = "NONE"

    with bind_correlation_context(
        correlation_id="corr-1",
        payment_id="pay-1",
        event_id="evt-1",
        operation="create",
        attempt=1,
    ):
        payload = json.loads(formatter.format(record))

    assert payload["level"] == "INFO"
    assert payload["service"] == "payment-processor"
    assert payload["message"] == "payment.created"
    assert payload["correlation_id"] == "corr-1"
    assert payload["payment_id"] == "pay-1"
    assert payload["event_id"] == "evt-1"
    assert payload["operation"] == "create"
    assert payload["attempt"] == 1
    assert payload["duration_ms"] == 12
    assert payload["error_code"] == "NONE"
    assert "timestamp" in payload


def test_secret_redaction_removes_credentials() -> None:
    settings = _settings()
    secrets = collect_secret_values(settings)
    message = (
        "key=local-dev-only-api-key "
        "db=postgresql+asyncpg://payments:db-secret@localhost:5432/payments "
        "mq=amqp://payments:mq-secret@localhost:5672/"
    )

    redacted = redact_text(message, secrets)

    assert "local-dev-only-api-key" not in redacted
    assert "db-secret" not in redacted
    assert "mq-secret" not in redacted
    assert "***" in redacted


def test_secret_fields_are_redacted_in_mapping() -> None:
    payload = {
        "api_key": "local-dev-only-api-key",
        "nested": {"password": "db-secret", "safe": "ok"},
    }

    redacted = redact_value(payload)

    assert redacted["api_key"] == "***"
    assert redacted["nested"]["password"] == "***"
    assert redacted["nested"]["safe"] == "ok"


def test_configure_logging_emits_json(capsys: pytest.CaptureFixture[str]) -> None:
    settings = _settings()
    configure_logging(settings)
    logger = logging.getLogger("payment_processor.test")

    logger.info("using %s", settings.api_key.get_secret_value())
    captured = capsys.readouterr().err
    payload = json.loads(captured.strip().splitlines()[-1])

    assert payload["message"] == "using ***"
    assert "local-dev-only-api-key" not in captured


@pytest.mark.asyncio
async def test_correlation_context_is_isolated_between_async_tasks() -> None:
    async def worker(correlation_id: str) -> str | None:
        with bind_correlation_context(correlation_id=correlation_id):
            await asyncio.sleep(0.01)
            return get_correlation_context().get("correlation_id")

    first, second = await asyncio.gather(worker("corr-a"), worker("corr-b"))

    assert first == "corr-a"
    assert second == "corr-b"
    assert get_correlation_context() == {}
