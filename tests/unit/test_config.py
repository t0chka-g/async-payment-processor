import pytest
from pydantic import ValidationError

from payment_processor.core.config import MAX_ATTEMPTS, Settings

pytestmark = pytest.mark.unit

_REQUIRED = {
    "app_env": "local",
    "api_key": "local-dev-only-api-key",
    "database_url": "postgresql+asyncpg://payments:payments@localhost:5432/payments",
    "rabbitmq_url": "amqp://payments:payments@localhost:5672/",
    "gateway_seed": "test-seed",
}


def build_settings(**overrides: object) -> Settings:
    """Создает настройки без чтения локального .env"""
    values = {**_REQUIRED, **overrides}
    return Settings(_env_file=None, **values)


def test_settings_load_defaults() -> None:
    settings = build_settings()

    assert settings.app_env.value == "local"
    assert settings.outbox_poll_interval == 0.5
    assert settings.outbox_batch_size == 50
    assert settings.processing_lease_ttl == 30
    assert settings.webhook_lease_ttl == 30
    assert settings.retry_base_delay == 2
    assert settings.consumer_prefetch == 8
    assert settings.consumer_concurrency == 4
    assert MAX_ATTEMPTS == 3
    assert settings.api_key.get_secret_value() == "local-dev-only-api-key"
    assert "payments:payments" not in repr(settings)


def test_missing_api_key_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("API_KEY", raising=False)
    values = {key: value for key, value in _REQUIRED.items() if key != "api_key"}

    with pytest.raises(ValidationError):
        Settings(_env_file=None, **values)


def test_empty_api_key_is_rejected() -> None:
    with pytest.raises(ValidationError):
        build_settings(api_key="   ")


def test_short_production_api_key_is_rejected() -> None:
    with pytest.raises(ValidationError):
        build_settings(app_env="production", api_key="short-key")


def test_weak_production_api_key_is_rejected() -> None:
    with pytest.raises(ValidationError):
        build_settings(app_env="production", api_key="passwordpassword")


def test_invalid_database_url_is_rejected() -> None:
    with pytest.raises(ValidationError):
        build_settings(database_url="sqlite:///tmp.db")


def test_invalid_rabbitmq_url_is_rejected() -> None:
    with pytest.raises(ValidationError):
        build_settings(rabbitmq_url="http://localhost:5672/")


def test_retry_base_delay_must_be_positive() -> None:
    with pytest.raises(ValidationError):
        build_settings(retry_base_delay=0)


def test_processing_lease_must_exceed_gateway_duration() -> None:
    with pytest.raises(ValidationError):
        build_settings(processing_lease_ttl=10, gateway_max_delay=5)


def test_webhook_lease_must_exceed_webhook_timeout() -> None:
    with pytest.raises(ValidationError):
        build_settings(webhook_lease_ttl=15, webhook_timeout=10)


def test_outbox_claim_ttl_must_exceed_publish_timeout() -> None:
    with pytest.raises(ValidationError):
        build_settings(outbox_claim_ttl=5, outbox_publish_timeout=5)


def test_gateway_delay_range_is_validated() -> None:
    with pytest.raises(ValidationError):
        build_settings(gateway_min_delay=6, gateway_max_delay=5)


def test_prefetch_must_cover_concurrency() -> None:
    with pytest.raises(ValidationError):
        build_settings(consumer_prefetch=2, consumer_concurrency=4)


def test_webhook_allowed_hosts_are_normalized() -> None:
    settings = build_settings(webhook_allowed_hosts="Example.COM, localhost")

    assert settings.allowed_webhook_hosts == frozenset({"example.com", "localhost"})
