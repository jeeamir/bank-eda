from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """All configuration comes from environment variables (or .env when run locally)."""

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    service_name: str = "account-service"
    log_level: str = "INFO"

    # SQLAlchemy-style URL, e.g. mysql+pymysql://user:pass@host:3306/account_db
    database_url: str
    kafka_bootstrap_servers: str

    topic_fraud_results: str = "fraud-results"
    topic_account_events: str = "account-events"
    consumer_group: str = "account-service"


settings = Settings()
