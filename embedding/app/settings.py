import os
from typing import Optional

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    project_root: str = os.path.dirname(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    )
    test_mode: bool = False
    workers_count: int = 1
    log_level: str = "info"
    REDIS_URL: str = "redis://redis:6379"
    sentry_dsn: Optional[str] = None
    sentry_environment: Optional[str] = None
    threads_count: int = 2


settings = Settings()
