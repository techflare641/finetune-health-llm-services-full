from typing import List

from helpers.elastic_utils import *
from helpers.logs import logger
from helpers.settings import settings
from ingestor.elastic_utils import (
    BadRequestError,
    ConnectionError,
    NotFoundError,
    get_base_mapping,
    get_es_client,
    refresh_index,
)


def list_docqa_for_user(user_id):
    client = get_es_client()
    results = client.search(
        index=settings.docqa_index_name,
        query={"match": {"user_id": user_id}},
        filter_path="hits.hits",
    )
    for r in results["hits"]["hits"]:
        kb = r["_source"]
        kb["_id"] = r["_id"]
        yield kb


async def async_update_files_status(kb: str, file_ids: List[str], status: str):
    client = get_es_async_client()
    await client.update(
        index=settings.docqa_index_name,
        id=kb,
        body={
            "script": {
                "lang": "painless",
                "params": {"file_ids": file_ids, "status": status},
                "source": """
                    for (int i = 0; i < ctx._source.files.size(); i++) { 
                        if (params.file_ids.contains(ctx._source.files[i].id)) {
                            ctx._source.files[i].status = params.status;
                        }
                    }
                """,
            }
        },
    )


def create_docqa_metadata_index():
    logger.debug(f"Create DocQA metadata index.")
    client = get_es_client()
    client.indices.create(
        index=settings.docqa_index_name,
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
                    "files": {
                        "properties": {
                            "id": {"type": "keyword", "index": True},
                            "filename": {"type": "keyword", "index": False},
                            "status": {"type": "keyword", "index": False},
                            "last_update": {
                                "type": "date",
                                "format": "epoch_second",
                                "index": False,
                            },
                        }
                    },
                    "save_path": {"type": "keyword", "index": False},
                    "user_id": {"type": "keyword", "index": False},
                    "name": {"type": "keyword", "index": True},
                    "description": {"type": "keyword", "index": False},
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
        ignore=[400],
    )


def create_docqa_template():
    try:
        logger.debug(f"Craete dataset template.")
        client = get_es_client()
        client.indices.put_index_template(
            name=f"docqa-template",
            index_patterns=[f"{settings.docqa_index_prefix}-*"],
            priority=1,
            template={
                "settings": {
                    "number_of_replicas": 0,
                    "number_of_shards": 1,
                    "refresh_interval": "-1",
                    "analysis": {
                        "analyzer": {
                            "default": {
                                "type": "standard",
                            }
                        }
                    },
                },
                "mappings": {
                    "properties": {
                        "text": {"type": "text"},
                        "timestamp": {"type": "long"},
                        "year": {"type": "integer"},
                        "file_path": {"type": "keyword"},
                        "file_id": {"type": "keyword"},
                        "file_name": {"type": "keyword"},
                        "file_name_upload": {
                            "type": "text",
                            "fields": {"keyword": {"type": "keyword"}},
                        },
                        "segment_id": {"type": "integer"},
                        "meta": {
                            "type": "object",
                            "properties": {
                                "prov": {
                                    "type": "nested",
                                    "properties": {
                                        "top": {"type": "float"},
                                        "left": {"type": "float"},
                                        "width": {"type": "float"},
                                        "height": {"type": "float"},
                                    },
                                },
                                "page_index": {"type": "integer"},
                                "section_position": {"type": "integer"},
                                "summary": {"type": "text"},
                                "topics": {"type": "keyword"},
                                "title": {"type": "text"},
                            },
                        },
                        "id": {"type": "keyword"},
                        "headings": {"type": "text"},
                        "captions": {"type": "text"},
                        "document": {"type": "text"},
                    }
                },
            },
            ignore=[409],
        )
    except BadRequestError as e:
        logger.exception(e)
        logger.warn("Failed to create dataset template.")


def get_documents_full_text_index(index: str):
    return f"{index}-full-text"


def get_docs(index):
    client = get_es_client()
    response = client.search(
        index=[index],
        timeout="60s",
        scroll="2m",
    )

    hits = response["hits"]["hits"]
    scroll_id = response["_scroll_id"]
    results = hits.copy()
    while len(hits):
        response = client.scroll(scroll_id=scroll_id, scroll="2m")
        hits = response["hits"]["hits"]
        scroll_id = response["_scroll_id"]
        results = results + hits

    return results


def get_file_docs(index, file_ids):
    client = get_es_client()
    query = {
        "bool": {
            "should": [{"match": {"file_id": file_id}} for file_id in file_ids],
            "minimum_should_match": 1,
        }
    }

    response = client.search(index=[index], query=query, scroll="2m", timeout="60s")

    hits = response["hits"]["hits"]
    scroll_id = response["_scroll_id"]
    results = hits.copy()

    while hits:
        response = client.scroll(scroll_id=scroll_id, scroll="2m")
        hits = response["hits"]["hits"]
        scroll_id = response["_scroll_id"]
        results.extend(hits)

    return results


def get_full_text_docs(index, file_ids):
    client = get_es_client()
    docs = client.mget(index=index, body={"ids": file_ids})
    return docs["docs"]


def update_doc(index, id, doc):
    client = get_es_client()
    res = client.update(index=index, id=id, doc=doc, refresh=True)
    return res


async def get_documents_full_text(
    client: AsyncElasticsearch,
    index: str,
):
    response = await client.search(
        index=get_documents_full_text_index(index),
        timeout="60s",
        filter_path="hits.hits",
    )
    if "hits" not in response:
        return []
    return response["hits"]["hits"]


def config_elastic_search():
    create_docqa_metadata_index()
    create_docqa_template()
