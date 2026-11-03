from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql+asyncpg://payments:payments@localhost:5432/payments"
    rabbit_url: str = "amqp://guest:guest@localhost:5672/"
    api_key: str = "change-me"
    # Shared secret for signing webhooks (HMAC-SHA256); the client verifies X-Signature with it.
    webhook_secret: str = "change-me-too"

    # Outbox relay
    outbox_poll_interval: float = 0.5
    outbox_batch_size: int = 100

    # Consumer: processing attempts before the message goes to the DLQ
    max_attempts: int = 3
    retry_base_delay: float = 1.0  # 1s, 2s, 4s
    webhook_timeout: float = 5.0
    # Messages processed concurrently by one consumer (RabbitMQ prefetch). Keep below the DB pool size.
    prefetch_count: int = 10
    # Processing lease: longer than gateway (<=5s) + webhook (5s) timeouts, so a live owner keeps it.
    # It is also how long a payment waits after its handler crashed before another one takes over.
    lease_seconds: int = 30
    # How often a duplicate checks whether the lease holder has finished or its lease has expired.
    lease_poll_interval: float = 1.0

    # Gateway emulation
    gateway_min_delay: float = 2.0
    gateway_max_delay: float = 5.0
    gateway_success_rate: float = 0.9


@lru_cache
def get_settings() -> Settings:
    return Settings()
