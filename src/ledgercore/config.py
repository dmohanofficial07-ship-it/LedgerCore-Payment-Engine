"""Runtime configuration loaded from environment variables."""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_env: str = "development"
    log_level: str = "INFO"
    database_url: str = "postgresql+asyncpg://ledgercore@localhost:5432/ledgercore"
    redis_url: str = "redis://localhost:6379/0"
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "ledger.transfers.v1"
    kafka_journal_topic: str = "ledger.journals.v1"
    kafka_dlq_topic: str = "ledger.transfers.dlq.v1"
    kafka_group_id: str = "ledgercore-reconciliation-v1"
    kafka_client_id: str = "ledgercore"
    db_pool_size: int = 10
    db_max_overflow: int = 10
    outbox_poll_seconds: float = 1.0
    outbox_batch_size: int = 50
    outbox_max_attempts: int = 5
    outbox_retry_base_seconds: float = 1.0
    outbox_retry_max_seconds: float = 300.0
    balance_cache_ttl_seconds: int = 30
    settlement_cache_ttl_seconds: int = 300

