"""Environment-backed project settings."""

from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration, overridable with environment variables or `.env`."""

    model_config = SettingsConfigDict(env_file=".env", env_prefix="", extra="ignore")

    xm_base_url: str = "https://servapibi.xm.com.co"
    xm_start_date: str = "2015-01-01"
    xm_end_date: str | None = None
    data_dir: Path = Path("data")
    xm_request_delay_seconds: float = 0.25
    xm_max_retries: int = 5
    # XM publishes recent days incomplete and corrects them later. Incremental loads re-read
    # this many days; 31 is the catalog's request limit, so it costs one or two calls per metric.
    xm_revision_days: int = 31
    silver_vacuum_hours: int = 168
    kafka_bootstrap_servers: str = "localhost:19092"
    schema_registry_url: str = "http://localhost:18081"
    minio_endpoint: str | None = None
    minio_access_key: str = "minioadmin"
    minio_secret_key: str = "minioadmin"
    minio_bucket: str = "power-market"
    minio_bronze_upload: bool = False
    lakehouse_uri: str = "./data/lakehouse"


settings = Settings()
