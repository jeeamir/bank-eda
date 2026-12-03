from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """All configuration comes from environment variables (or .env when run locally)."""

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    service_name: str = "fraud-service"
    log_level: str = "INFO"

    database_url: str
    kafka_bootstrap_servers: str

    topic_transactions: str = "transactions"
    topic_fraud_results: str = "fraud-results"
    consumer_group: str = "fraud-service"


settings = Settings()