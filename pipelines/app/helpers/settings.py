import json
import os
from multiprocessing import cpu_count
from typing import Dict, List, Literal, Optional, Annotated

import psutil
from pydantic import field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

ram_size_in_gb = psutil.virtual_memory().total // (1024 ** 3)


class Settings(BaseSettings):
    project_root: str = os.path.dirname(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    )
    run_mode: str = "search"
    test_mode: bool = True
    on_emr: bool = False
    keep_spark_ui_alive: bool = False
    product_name: str = "Medical Chatbot"

    # TODO - Update the following values for PROD !!
    snapshot_bucket: str = ""
    delta_repo_name: str = "s3_backup_repo_delta"
    delta_index_name: str = "snapshot-delta-tracker"
    delta_policy_name: str = "delta-snapshot-policy"
    delta_snapshot_name: str = "daily-snapshots-delta"
    delta_policy_schedule: str = "0 0 0 1 1 ?"
    backup_indexes: List[str] = ["dataset-e5-biorxiv", "dataset-e5-medrxiv", "dataset-e5-pubmed"]
    do_backup_management: bool = False

    delta_data_path: str = "snapshot_deltas"
    backup_data_path: str = "snapshots"

    backup_repo_name: str = "s3_backup_repo"
    backup_policy_name: str = "daily-snapshot-policy"
    backup_snapshot_name: str = "daily-snapshots"
    backup_policy_schedule: str = "0 0 12 1/1 * ? *"

    elastic_port: str = "9201"
    is_producer_env: bool = False

    elastic_host: str = "http://localhost"
    elastic_use_ssl: bool = False
    elastic_user: Optional[str] = None
    elastic_pass: Optional[str] = None
    elastic_cert_allow_self_sign: bool = False
    elastic_cert_path: Optional[str] = None
    elastic_max_shards_size: str = "10G"
    elastic_number_of_replicas: int = 0
    elastic_number_of_shards: int = 8
    elastic_batch_size_bytes: str = "10mb"
    elastic_batch_size_entries: int = 5120

    elastic_write_operation: str = "index"

    aws_access_key_id: Optional[str] = None
    aws_secret_access_key: Optional[str] = None
    aws_session_token: Optional[str] = None

    jsl_data_bucket: str = ""

    data_paths: Annotated[Optional[List[str]], NoDecode] = []

    spark_master: str = "local[*]"
    spark_driver_memory: str = f"{ram_size_in_gb}G"
    spark_cpu_cores: int = cpu_count()
    spark_log_level: str = "WARN"
    spark_temp_directory: str = "/tmp/jsl_ingestor/spark/"
    spark_max_partition_size: int = 1 * (1024 ** 3)  # 1GB
    load_batch_size: int = 32000
    skip_batches: int = 0
    embedding_batch_size: int = 1

    embedding: str = "bge_small_en_v1_5"

    log_level: str = "DEBUG"
    log_file: Optional[str] = None

    dataset_index_prefix: str = "dataset"
    metadata_index_name: str = "available-datasets"
    es_write_error_index_name: str = "ingestorfailures"
    parsing_error_index_name: str = "parsing-errors"
    docqa_index_name: str = "available-doc-qas"

    pubmed_mesh_index_name: str = "pubmed-mesh-term"
    specialty_index_names: List[str] = ["specialty-otolaryngology"]

    docqa_index_prefix: str = "docqa"
    docqa_storage_path: str = "/docqa/files"
    docqa_max_file_size: int = 10 * 1024 * 1024  # 10MB
    docqa_file_count_limit: int = 10
    docqa_ingestors_workers: int = 16
    docqa_experimental_version: bool = False

    incremental_ingestion: bool = True
    force_reingest_indexes: bool = False
    ingest_missing_docs: bool = False
    update_metadata_only: bool = False
    ingest_on_startup: bool = True
    ingestor_cron_tab: str = "0 4 * * *"

    chatui_secret_key: Optional[str] = None
    
    temp_api_key: Optional[str] = None
    temp_llm_server_url: Optional[str] = None#"https://api.openai.com/v1"
    temp_api_model: Optional [str] = None#"gpt-4o"

    min_chunk_length: int = 1000
    max_chunk_length: int = 2000
    
    serving_port: int = 8000
    serving_workers: int = 4

    sentry_dsn: Optional[str] = None
    sentry_environment: Optional[str] = None

    configs: Optional[Dict[str, str]] = {}

    # llm_serving related
    llm_serving_api_key: Optional[str] = None
    llm_serving_authorization: Optional[str] = None
    llm_serving_url: Optional[str] = None

    # Queueing related
    REDIS_URL: str = "redis://redis:6379"
    META_ANALYSIS_UPDATES_CHANNEL: str = "metaanalysischannel"
    META_ANALYSIS_EXTRACTION_QUEUE: str = "extractionqueue"
    META_ANALYSIS_BASE_QUEUE: str = "metaanalysisqueue"

    worker_prefetch_multiplier: int = 4
    workers_count: int = 4

    # DB related
    DB_USERNAME: str = "llm_services"
    DB_PASSWORD: str = "llm_services"
    DB_HOSTNAME: str = "postgres"
    DB_NAME: str = "llm_services"

    # Document de-duplication related
    dedup_method: Literal["minHashLSH", "cosine_similarity"] = "cosine_similarity"
    dedup_threshold: float = 0.95
    shingler_k: Optional[int] = None  # only for minHashLSH

    # Default cache settings
    default_cache_ttl: int = 15

    @property
    def spark_partition_size(self):
        return self.spark_cpu_cores * 3

    @property
    def logger_name(self):
        return "Ingestor" if self.run_mode == "ingestor" else "Search API"

    model_config = SettingsConfigDict(case_sensitive=False)

    @field_validator('data_paths', mode='before')
    @classmethod
    def decode_data_paths(cls, value) -> List[str]:
        if isinstance(value, list) and all(isinstance(item, str) for item in value):
            return value
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value.split(",")


settings = Settings()
