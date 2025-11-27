from elasticsearch import (
    AsyncElasticsearch,
    BadRequestError,
    ConflictError,
    ConnectionError,
    Elasticsearch,
    NotFoundError,
)

from .logs import logger
from .settings import settings

client = None
async_client = None


def get_es_configs():
    return {
        "hosts": [f"{settings.elastic_host}:{settings.elastic_port}"],
        "basic_auth": (settings.elastic_user, settings.elastic_pass)
        if settings.elastic_user
        else None,
        "verify_certs": not settings.elastic_cert_allow_self_sign,
        "ca_certs": settings.elastic_cert_path,
    }


def get_es_client() -> Elasticsearch:
    global client
    if client:
        return client
    client = Elasticsearch(**get_es_configs())
    return client


def get_es_async_client() -> AsyncElasticsearch:
    global async_client
    if async_client:
        return async_client
    async_client = AsyncElasticsearch(**get_es_configs())
    return async_client


def create_metadata_index():
    try:
        logger.debug(f"Create metadata index.")
        client = get_es_client()
        client.indices.create(
            index=settings.metadata_index_name,
            body={
                "settings": {"number_of_replicas": 0},
                "mappings": {
                    "properties": {
                        "embedding": {"type": "keyword", "index": False},
                        "dims": {"type": "integer", "index": False},
                        "total_docs": {"type": "integer", "index": False},
                        "total_files": {"type": "integer", "index": False},
                        "last_update": {
                            "type": "date",
                            "format": "epoch_second",
                            "index": True,
                        },
                        "created_at": {
                            "type": "date",
                            "format": "epoch_second",
                            "index": False,
                        },
                        "created_by": {"type": "keyword", "index": False},
                        "read_path": {"type": "keyword", "index": True},
                        "save_path": {"type": "keyword", "index": False},
                        "text_field": {"type": "keyword", "index": False},
                        "name": {"type": "keyword", "index": True},
                        "function": {"type": "keyword", "index": True},
                        "types": {"type": "keyword", "index": False},
                        "description": {"type": "keyword", "index": False},
                        "credentails": {
                            "type": "object",
                            "enabled": False,
                            "dynamic": True,
                        },
                        "status": {"type": "keyword", "index": True},
                        "display_type": {"type": "keyword", "index": True},
                        "configs": {
                            "type": "object",
                            "enabled": False,
                            "dynamic": True,
                        },
                        "last_error": {
                            "enabled": False,
                            "properties": {
                                "message": {"type": "keyword"},
                                "timestamp": {"type": "date", "format": "epoch_second"},
                            },
                        },
                    }
                },
            },
        )
    except BadRequestError as e:
        if e.error == "resource_already_exists_exception":
            logger.debug(e.message)
        else:
            logger.exception(e)
            logger.warn("Failed to create metadata index mapping.")
            exit()

def create_parsing_error_index():
    try:
        logger.debug("Create parsing error index.")
        client = get_es_client()
        client.indices.create(
            index=settings.parsing_error_index_name,
            body={
                "settings": {"number_of_replicas": 0},
                "mappings": {
                    "properties": {
                        "file_path": {"type": "keyword"},
                        "error_message": {"type": "keyword", "index": False},
                        "stack_trace": {"type": "text", "index": False},
                        "timestamp": {"type": "date", "format": "epoch_millis"},
                    }
                },
            },
        )
    except BadRequestError as e:
        if e.error == "resource_already_exists_exception":
            logger.debug(e.message)
        else:
            logger.exception(e)
            logger.warn("Failed to create parsing error index.")
            exit()

def create_es_write_errors_index():
    try:
        logger.debug("Create es write errors index.")
        client = get_es_client()
        client.indices.create(
            index=settings.es_write_error_index_name
        )
    except BadRequestError as e:
        if e.error == "resource_already_exists_exception":
            logger.debug(e.message)
        else:
            logger.exception(e)
            logger.warn("Failed to create es write errors index.")
            exit()