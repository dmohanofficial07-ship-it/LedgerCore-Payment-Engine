"""Runtime configuration loaded from environment variables."""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_env: str = "development"
    log_level: str = "INFO"
    database_url: str = "postgresql+asyncpg://ledgercore@localhost:5432/ledgercore"
    redis_url: str = "redis://localhost:6379/0"
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "ledger.journals.v1"
    kafka_client_id: str = "ledgercore"
    db_pool_size: int = 10
    db_max_overflow: int = 10
    outbox_poll_seconds: float = 1.0
    outbox_batch_size: int = 50

