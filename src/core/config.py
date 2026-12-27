from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql+asyncpg://ledger:ledger@localhost:5432/ledger"
    db_pool_size: int = 30
    db_max_overflow: int = 10
    # READ COMMITTED + pessimistic row locks is the default; SERIALIZABLE is supported
    # (serialization failures are retried by the service). See docs/adr/0002.
    db_isolation_level: str = "READ COMMITTED"
    max_transaction_retries: int = 5
    # Optional API key auth & token-bucket rate limiting (disabled by default)
    auth_enabled: bool = False
    bootstrap_admin_key: str | None = None
    rate_limit_enabled: bool = False
    rate_limit_rpm: int = 120
    rate_limit_burst: int = 30
    outbox_max_attempts: int = 5
    # HTTP hardening & background worker
    max_request_body_bytes: int = 1_048_576
    outbox_poll_interval_seconds: float = 1.0
    outbox_batch_size: int = 50


@lru_cache
def get_settings() -> Settings:
    return Settings()
