from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """All configuration comes from environment variables (or .env when run locally)."""

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    service_name: str = "transaction-service"
    log_level: str = "INFO"

    database_url: str
    # read replica for GET requests; empty -> reads go to the primary
    database_read_url: str | None = None
    kafka_bootstrap_servers: str

    topic_transactions: str = "transactions"
    topic_fraud_results: str = "fraud-results"
    topic_account_events: str = "account-events"
    consumer_group: str = "transaction-service"


settings = Settings()