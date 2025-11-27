from typing import Optional, List

from pydantic import BaseSettings


class Settings(BaseSettings):
    serving_port: int = 8000
    serving_workers: int = 1
    tools_workers: int = 1
    test_mode: Optional[bool] = False
    logger_name: Optional[str] = "JSL Tools"
    log_level: Optional[str] = "INFO"
    spark_memory: str = "16G"
    api_key: str = "d6e7954f-0c69-4d39-9a3c-c5caee86e9d1"

    serper_api_key: Optional[str] = None

    aws_access_key_id: Optional[str] = ""
    aws_secret_access_key: Optional[str] = ""

    sentry_dsn: Optional[str] = None
    sentry_environment: Optional[str] = None

    license_key: str
    license_secret: str = "DUMMY_SECRET"

    psql_user: str = "myuser"
    psql_password: str = "mypassword"
    psql_host: str = "localhost"
    psql_port: int = 5435
    psql_db: str = "nppes"

    llm_serving_api_key: Optional[str] = None
    llm_serving_authorization: Optional[str] = None
    llm_serving_url: Optional[str] = None


    preload_pipelines: Optional[List[str]] = [
        "Deidentification",
        "Obfuscation",
        "GeneralMedicalNER",
        "OncologyMedicalNER",
        "MedicationMedicalNER",
    ]

    class Config:
        case_sensitive = False



settings = Settings()
