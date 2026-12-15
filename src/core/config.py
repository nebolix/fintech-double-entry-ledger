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


@lru_cache
def get_settings() -> Settings:
    return Settings()
