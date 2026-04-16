from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    app_name: str = Field(default="async-payment-processing-engine", alias="APP_NAME")
    app_env: str = Field(default="development", alias="APP_ENV")
    app_host: str = Field(default="127.0.0.1", alias="APP_HOST")
    app_port: int = Field(default=8000, alias="APP_PORT")
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")

    sqlite_db_path: Path = Field(default=Path("data/state.db"), alias="SQLITE_DB_PATH")

    queue_maxsize: int = Field(default=100, alias="QUEUE_MAXSIZE")
    worker_count: int = Field(default=4, alias="WORKER_COUNT")
    retry_worker_count: int = Field(default=2, alias="RETRY_WORKER_COUNT")
    max_retry_attempts: int = Field(default=4, alias="MAX_RETRY_ATTEMPTS")
    base_retry_delay_seconds: float = Field(default=0.5, alias="BASE_RETRY_DELAY_SECONDS")
    max_retry_delay_seconds: float = Field(default=8.0, alias="MAX_RETRY_DELAY_SECONDS")
    processing_timeout_seconds: float = Field(default=3.0, alias="PROCESSING_TIMEOUT_SECONDS")
    shutdown_grace_period_seconds: float = Field(
        default=10.0,
        alias="SHUTDOWN_GRACE_PERIOD_SECONDS",
    )

    downstream_concurrency_limit: int = Field(default=3, alias="DOWNSTREAM_CONCURRENCY_LIMIT")
    downstream_min_delay_ms: int = Field(default=100, alias="DOWNSTREAM_MIN_DELAY_MS")
    downstream_max_delay_ms: int = Field(default=1200, alias="DOWNSTREAM_MAX_DELAY_MS")
    downstream_timeout_probability: float = Field(
        default=0.10,
        alias="DOWNSTREAM_TIMEOUT_PROBABILITY",
    )
    downstream_transient_failure_probability: float = Field(
        default=0.15,
        alias="DOWNSTREAM_TRANSIENT_FAILURE_PROBABILITY",
    )
    downstream_permanent_failure_probability: float = Field(
        default=0.05,
        alias="DOWNSTREAM_PERMANENT_FAILURE_PROBABILITY",
    )
    downstream_blocking_call_probability: float = Field(
        default=0.08,
        alias="DOWNSTREAM_BLOCKING_CALL_PROBABILITY",
    )

    burst_batch_size: int = Field(default=25, alias="BURST_BATCH_SIZE")
    burst_duplicate_ratio: float = Field(default=0.10, alias="BURST_DUPLICATE_RATIO")
    burst_interval_ms: int = Field(default=50, alias="BURST_INTERVAL_MS")

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=True,
        extra="ignore",
        populate_by_name=True,
    )

    @property
    def database_url(self) -> str:
        return str(self.sqlite_db_path)

    def ensure_data_dir(self) -> None:
        self.sqlite_db_path.parent.mkdir(parents=True, exist_ok=True)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    settings = Settings()
    settings.ensure_data_dir()
    return settings
