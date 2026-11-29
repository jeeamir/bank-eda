from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """All configuration comes from environment variables (or .env when run locally)."""

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    service_name: str = "notification-service"
    log_level: str = "INFO"

    # root user is created in the "admin" database, hence ?authSource=admin
    mongo_url: str
    mongo_db_name: str = "notifications_db"
    kafka_bootstrap_servers: str

    topic_fraud_results: str = "fraud-results"
    topic_account_events: str = "account-events"
    consumer_group: str = "notification-service"


settings = Settings()
