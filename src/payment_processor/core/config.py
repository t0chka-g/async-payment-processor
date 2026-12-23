"""Типизированная конфигурация приложения и проверка инвариантов запуска"""

from decimal import Decimal
from enum import StrEnum
from functools import lru_cache
from typing import Self
from urllib.parse import urlparse

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from payment_processor.domain.policies import MAX_ATTEMPTS as MAX_ATTEMPTS

# Запас на фиксацию результата после внешней операции
LEASE_PERSIST_MARGIN_SECONDS = 5.0

_WEAK_API_KEYS = frozenset(
    {
        "changeme",
        "secret",
        "password",
        "api_key",
        "apikey",
        "api-key",
        "passwordpassword",
    }
)
_MIN_API_KEY_LENGTH = {
    "production": 16,
    "local": 8,
    "test": 8,
}


class AppEnv(StrEnum):
    """Профиль окружения приложения"""

    LOCAL = "local"
    TEST = "test"
    PRODUCTION = "production"


class Settings(BaseSettings):
    """Настройки сервиса, загружаемые из переменных окружения"""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    app_env: AppEnv
    api_key: SecretStr
    database_url: SecretStr
    rabbitmq_url: SecretStr
    gateway_seed: str
    log_level: str = "INFO"
    service_name: str = "payment-processor"

    outbox_poll_interval: float = Field(default=0.5, gt=0)
    outbox_batch_size: int = Field(default=50, ge=1)
    outbox_claim_ttl: float = Field(default=30.0, gt=0)
    outbox_publish_timeout: float = Field(default=5.0, gt=0)
    outbox_publish_concurrency: int = Field(default=8, ge=1)
    outbox_retry_base_delay: float = Field(default=1.0, gt=0)
    outbox_max_retry_delay: float = Field(default=60.0, gt=0)

    processing_lease_ttl: float = Field(default=30.0, gt=0)
    webhook_lease_ttl: float = Field(default=30.0, gt=0)
    recovery_poll_interval: float = Field(default=5.0, gt=0)
    recovery_batch_size: int = Field(default=50, ge=1)
    consumer_concurrency: int = Field(default=4, ge=1)
    consumer_prefetch: int = Field(default=8, ge=1)
    retry_base_delay: float = Field(default=2.0, gt=0)

    webhook_timeout: float = Field(default=10.0, gt=0)
    webhook_connect_timeout: float = Field(default=2.0, gt=0)
    webhook_read_timeout: float = Field(default=5.0, gt=0)
    webhook_allow_http: bool = False
    webhook_allowed_hosts: str = ""

    gateway_min_delay: float = Field(default=2.0, ge=0)
    gateway_max_delay: float = Field(default=5.0, ge=0)
    gateway_success_rate: Decimal = Field(default=Decimal("0.9"), gt=0, le=1)

    shutdown_deadline: float = Field(default=30.0, gt=0)

    @field_validator("log_level")
    @classmethod
    def validate_log_level(cls, value: str) -> str:
        """Проверяет допустимый уровень логирования"""
        normalized = value.upper()
        allowed = {"CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG"}
        if normalized not in allowed:
            raise ValueError("LOG_LEVEL must be a standard logging level")
        return normalized

    @field_validator("gateway_seed")
    @classmethod
    def validate_gateway_seed(cls, value: str) -> str:
        """Отклоняет пустой seed эмулятора"""
        if not value.strip():
            raise ValueError("GATEWAY_SEED must not be empty")
        return value

    @field_validator("api_key")
    @classmethod
    def validate_api_key_present(cls, value: SecretStr) -> SecretStr:
        """Отклоняет пустой API-ключ"""
        if not value.get_secret_value().strip():
            raise ValueError("API_KEY must not be empty")
        return value

    @field_validator("database_url")
    @classmethod
    def validate_database_url(cls, value: SecretStr) -> SecretStr:
        """Проверяет схему и обязательные части DATABASE_URL"""
        parsed = urlparse(value.get_secret_value())
        if parsed.scheme not in {"postgresql", "postgresql+asyncpg"}:
            raise ValueError("DATABASE_URL must use postgresql or postgresql+asyncpg")
        if not parsed.hostname or not parsed.path or parsed.path == "/":
            raise ValueError("DATABASE_URL must include host and database name")
        return value

    @field_validator("rabbitmq_url")
    @classmethod
    def validate_rabbitmq_url(cls, value: SecretStr) -> SecretStr:
        """Проверяет схему RABBITMQ_URL"""
        parsed = urlparse(value.get_secret_value())
        if parsed.scheme not in {"amqp", "amqps"}:
            raise ValueError("RABBITMQ_URL must use amqp or amqps")
        if not parsed.hostname:
            raise ValueError("RABBITMQ_URL must include host")
        return value

    @model_validator(mode="after")
    def validate_runtime_invariants(self) -> Self:
        """Проверяет секреты, retry, lease и связанные таймауты"""
        api_key = self.api_key.get_secret_value()
        min_length = _MIN_API_KEY_LENGTH[self.app_env.value]
        if len(api_key) < min_length:
            raise ValueError(f"API_KEY must be at least {min_length} characters")
        if self.app_env is AppEnv.PRODUCTION and api_key.lower() in _WEAK_API_KEYS:
            raise ValueError("Weak API_KEY values are not allowed in production")

        if self.gateway_min_delay > self.gateway_max_delay:
            raise ValueError("GATEWAY_MIN_DELAY must be <= GATEWAY_MAX_DELAY")

        if self.retry_base_delay <= 0:
            raise ValueError("RETRY_BASE_DELAY must be positive")

        processing_min_ttl = self.gateway_max_delay + LEASE_PERSIST_MARGIN_SECONDS
        if self.processing_lease_ttl <= processing_min_ttl:
            raise ValueError(
                "PROCESSING_LEASE_TTL must exceed GATEWAY_MAX_DELAY plus persist margin"
            )

        webhook_min_ttl = self.webhook_timeout + LEASE_PERSIST_MARGIN_SECONDS
        if self.webhook_lease_ttl <= webhook_min_ttl:
            raise ValueError(
                "WEBHOOK_LEASE_TTL must exceed WEBHOOK_TIMEOUT plus persist margin"
            )

        if self.outbox_claim_ttl <= self.outbox_publish_timeout:
            raise ValueError("OUTBOX_CLAIM_TTL must exceed OUTBOX_PUBLISH_TIMEOUT")

        if self.outbox_max_retry_delay < self.outbox_retry_base_delay:
            raise ValueError(
                "OUTBOX_MAX_RETRY_DELAY must be >= OUTBOX_RETRY_BASE_DELAY"
            )

        if self.webhook_connect_timeout > self.webhook_timeout:
            raise ValueError("WEBHOOK_CONNECT_TIMEOUT must be <= WEBHOOK_TIMEOUT")
        if self.webhook_read_timeout > self.webhook_timeout:
            raise ValueError("WEBHOOK_READ_TIMEOUT must be <= WEBHOOK_TIMEOUT")

        if self.consumer_prefetch < self.consumer_concurrency:
            raise ValueError("CONSUMER_PREFETCH must be >= CONSUMER_CONCURRENCY")

        return self

    @property
    def allowed_webhook_hosts(self) -> frozenset[str]:
        """Возвращает нормализованный allowlist webhook-хостов"""
        hosts = {
            host.strip().lower()
            for host in self.webhook_allowed_hosts.split(",")
            if host.strip()
        }
        return frozenset(hosts)

    @property
    def is_test_profile(self) -> bool:
        """Показывает, включен ли тестовый профиль"""
        return self.app_env is AppEnv.TEST


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Загружает и кэширует настройки процесса"""
    return Settings()


def clear_settings_cache() -> None:
    """Сбрасывает кэш настроек для тестов"""
    get_settings.cache_clear()
