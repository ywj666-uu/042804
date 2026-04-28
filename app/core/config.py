import os
from typing import Optional, List
from pydantic_settings import BaseSettings
from functools import lru_cache


class Settings(BaseSettings):
    APP_NAME: str = "Async Task Scheduler"
    APP_VERSION: str = "1.0.0"
    DEBUG: bool = True
    
    DATABASE_URL: str = "sqlite+aiosqlite:///./test.db"
    SYNC_DATABASE_URL: str = "sqlite:///./test.db"
    
    JWT_SECRET_KEY: str = "your-super-secret-key-change-in-production"
    JWT_ALGORITHM: str = "HS256"
    JWT_ACCESS_TOKEN_EXPIRE_MINUTES: int = 30
    
    CELERY_BROKER_URL: str = "redis://localhost:6379/0"
    CELERY_RESULT_BACKEND: str = "redis://localhost:6379/0"
    
    CELERY_TASK_MAX_RETRIES: int = 5
    CELERY_TASK_RETRY_BACKOFF: bool = True
    CELERY_TASK_RETRY_BACKOFF_MAX: int = 600
    CELERY_TASK_RETRY_JITTER: bool = True
    CELERY_ACKS_LATE: bool = True
    CELERY_WORKER_PREFETCH_MULTIPLIER: int = 1
    
    CELERY_DEAD_LETTER_EXCHANGE: str = "dlx"
    CELERY_DEAD_LETTER_QUEUE: str = "dead_letter"
    CELERY_DEAD_LETTER_ROUTING_KEY: str = "dead_letter"
    
    PROMETHEUS_ENABLED: bool = True
    PROMETHEUS_PORT: int = 9090
    PROMETHEUS_METRICS_PATH: str = "/metrics"
    
    WEBSOCKET_ENABLED: bool = True
    WEBSOCKET_HEARTBEAT_INTERVAL: int = 30
    
    SMTP_ENABLED: bool = False
    SMTP_HOST: str = "smtp.example.com"
    SMTP_PORT: int = 587
    SMTP_USERNAME: str = ""
    SMTP_PASSWORD: str = ""
    SMTP_USE_TLS: bool = True
    SMTP_FROM_EMAIL: str = "no-reply@example.com"
    SMTP_ALERT_RECIPIENTS: List[str] = []
    
    WEBHOOK_ENABLED: bool = False
    WEBHOOK_URLS: List[str] = []
    WEBHOOK_TIMEOUT: int = 10
    WEBHOOK_RETRY_COUNT: int = 3
    
    ALERT_ON_FAILED_TASK: bool = True
    ALERT_ON_SUCCESS_RATE_DROP: bool = True
    ALERT_SUCCESS_RATE_THRESHOLD: float = 0.9
    
    class Config:
        env_file = ".env"
        case_sensitive = True


@lru_cache()
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
