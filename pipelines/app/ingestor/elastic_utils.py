import time
from datetime import datetime, timezone
from typing import Literal

from elasticsearch import BadRequestError
import sentry_sdk
from embedding.embeddings import get_embedding_dims
from helpers.elastic_utils import *
from helpers.logs import logger
from helpers.settings import settings

client = None


def get_index_last_update(index_path):
    logger.debug("Get index last update.  index=" + index_path)
    client = get_es_client()
    try:
        result = client.get(index=settings.metadata_index_name, id=index_path)
        document_data = result["_source"]
        last_update = document_data["last_update"]
        timestamp = datetime.fromtimestamp(last_update, timezone.utc)
        return timestamp
    except Exception as e:
        logger.debug(f"No index found. index={index_path}")
        return None


def refresh_index(index_path):
    try:
        logger.debug("Refresh index for index=" + index_path)
        client = get_es_client()
        client.indices.refresh(index=index_path)
    except Exception as e:
        logger.exception(e)
        logger.warn("Failed to refresh indice in elastic search!")


def create_dataset_metadata(index_path, name, function_name):
    logger.debug("Create metadata for index=" + index_path)
    client = get_es_client()
    timestamp = int(time.time())
    doc = {
        "name": name,
        "types": None,
        "credentials": None,
        "total_files": 0,
        "created_at": timestamp,
        "status": "PROCESSING",
        "created_by": "INGESTOR",
        "function": function_name,
        "configs": {},
    }
    client.create(
        index=settings.metadata_index_name, id=index_path, body=doc, ignore=[400, 409]
    )


def count_docs_in_index(index_path):
    client = get_es_client()
    response = client.count(
        index=index_path,
    )
    return response["count"]


def count_files_in_index(index_path):
    client = get_es_client()
    response = client.search(
        index=index_path,
        body={
            "_source": ["aggregations"],
            "size": 0,
            "aggs": {
                "unique_values": {
                    "cardinality": {
                        "field": "article_id.keyword",
                    }
                }
            },
        },
    )
    return response["aggregations"]["unique_values"]["value"]


def get_sub_kbs(parent_kb_index: str):
    """
    Retrieve sub-knowledge bases associated with a given parent index name.

    Args:
        parent_index_name (str): The name of the parent index to search for sub-knowledge bases.

    Returns:
        dict: A dictionary mapping sub-knowledge base IDs to their metadata.
    """
    client = get_es_client()
    response = client.search(
        index=settings.metadata_index_name,
        body={"query": {"term": {"parent.keyword": parent_kb_index}}},
    )
    sub_kbs = {hit["_id"]: hit["_source"] for hit in response["hits"]["hits"]}
    return sub_kbs


def get_kb_docs_count(
    kb_id: str,
    count_type: Literal["source_docs", "splits"] = "splits",
    abstract_missing_index: str = None,
) -> int:
    """
    Count documents splits or unique source docs for a kb.

    Args:
        kb_id (str): id of the kb
        count_type (Literal): "splits" for doc count, "source_docs" for unique article count.
        abstract_missing_index (str, optional): abstract missing index name for the given kb

    Returns:
        int: The count result.
    """
    client = get_es_client()

    # get kb and sub-kbs metadata
    results = client.search(
        index=settings.metadata_index_name,
        body={
            "query": {
                "bool": {
                    "should": [
                        {"term": {"_id": kb_id}},
                        {"term": {"parent.keyword": kb_id}},
                    ],
                    "minimum_should_match": 1,
                }
            }
        },
    )
    kbs_metadata = {hit["_id"]: hit["_source"] for hit in results["hits"]["hits"]}
    has_sub_kbs = any(kb_metadata.get("parent") == kb_id for _, kb_metadata in kbs_metadata.items())
    is_sub_kb = kbs_metadata[kb_id].get("parent") is not None
    try:
        if is_sub_kb:
            index = kbs_metadata[kb_id]["parent"]
            query = {"term": {"sources.keyword": kbs_metadata[kb_id]["source"]}}
        else:
            # Exclude the docs from sub-kbs
            index = kb_id
            query = {
                "bool": {
                    "should": [
                        {"bool": {"must_not": {"exists": {"field": "added_from"}}}},
                        {"term": {"added_from": ""}},
                    ],
                    "minimum_should_match": 1,
                }
            } if has_sub_kbs else None

        query_indices = (
            [index, abstract_missing_index] if abstract_missing_index else index
        )

        if count_type == "splits":
            response = client.count(
                index=query_indices, body={"query": query} if query else None
            )
            return response["count"]
        else:
            body = {
                    "_source": ["aggregations"],
                    "size": 0,
                    "aggs": {
                        "unique_values": {
                            "cardinality": {
                                "field": "article_id.keyword",
                            }
                        }
                    },
                }
            if query:
                body["query"] = query
            response = client.search(
                index=query_indices,
                body=body,
            )
            return response["aggregations"]["unique_values"]["value"]
    except NotFoundError:
        return 0


def alert_for_new_errors(start_timestamp: float, es_index_name: str):
    client = get_es_client()
    timestamp_epoch_millis = int(start_timestamp * 1000)

    def _fetch_errors(index_name, timestamp_field):
        response = client.search(
            index=index_name,
            body={"query": {"range": {timestamp_field: {"gt": timestamp_epoch_millis}}}},
        )
        return response["hits"]["hits"]

    errors = {
        "parsing-error": _fetch_errors(settings.parsing_error_index_name, "timestamp"),
        "ingestor-failure": _fetch_errors(settings.es_write_error_index_name, "@timestamp"),
    }

    # send each error to Sentry
    for error_type, errors_list in errors.items():
        for error in errors_list:
            error_data = error["_source"]
            error_message = (
                error_data.get("error_message", "Unknown error")
                if error_type == "parsing-error"
                else error_data.get("message", "Unknown error")
            )

            with sentry_sdk.push_scope() as scope:
                scope.set_tag("es_index", es_index_name)
                scope.set_tag("error_type", error_type)
                scope.set_extra("error_details", error_data)
                sentry_sdk.capture_message(error_message, level="error")
    logger.debug(
        f"{len(errors['parsing-error'])} parsing-errors and {len(errors['ingestor-failure'])} ingestor-failures sent to sentry."
    )


def update_metadata_index(
    ingestor=None,
    index_path=None,
    error=None,
    completed=False,
    new_doc_ingested=False,
    updated_upto=int(time.time())
):
    try:
        logger.debug("Updating metadata for index=" + ingestor.es_index_name)

        client = get_es_client()
        if ingestor:
            index_path = ingestor.es_index_name
        elif not index_path:
            raise ValueError("Failed to udpate metadata for unknown index.")

        timestamp = int(time.time())

        sub_kbs = get_sub_kbs(index_path)
        body = {
            kb_id: {
                "doc": {}
            }
            for kb_id in [index_path, *sub_kbs.keys()]
        }

        if ingestor:
            abstract_missing_index = getattr(
                ingestor, "abstract_missing_index_name", None
            )

            # update metadata for parent-kb and sub-kbs if available
            for kb_id in [index_path, *sub_kbs.keys()]:
                body[kb_id]["doc"].update(
                    {
                        "embedding": ingestor.embedding.name,
                        "dims": ingestor.embedding.dims,
                        "total_docs": get_kb_docs_count(kb_id, abstract_missing_index),
                        "read_path": ingestor.read_path,
                        "save_path": ingestor.save_path,
                        "text_field": ingestor.text_field,
                        "status": "PROCESSING",
                    }
                )

        if error:
            for kb_id in [index_path, *sub_kbs.keys()]:
                body[kb_id]["doc"].update(
                    {
                        # "status": "ERROR", TODO check if ERROR status is necessary
                        "last_error": {"message": error, "timestamp": timestamp},
                    }
                )

        if completed:
            for kb_id in [index_path, *sub_kbs.keys()]:
                # Perform the search with the aggregation query
                body[kb_id]["doc"].update(
                    {
                        "status": "COMPLETED",
                        "total_files": get_kb_docs_count(
                            kb_id=kb_id,
                            count_type="source_docs",
                            abstract_missing_index=abstract_missing_index,
                        ),
                    }
                )
                if not error and new_doc_ingested:
                    body[kb_id]["doc"]["last_update"] = updated_upto

        for kb_id in [index_path, *sub_kbs.keys()]:
            if not body[kb_id]["doc"]:
                del body[kb_id]["doc"]

            client.update(
                index=settings.metadata_index_name,
                id=kb_id,
                body=body[kb_id],
            )

    except Exception as e:
        if isinstance(e, NotFoundError):
            logger.info(f"Knowledge base {index_path} not found. maybe deleted?")
            # TODO should remove ingested datas?
            # client.indices.delete(index_path)
            raise e
        logger.exception(e)
        logger.warn("Failed to update indice metadata in elastic search!")


def list_knowledge_bases(custom=False, pendings=False, client=None):
    try:
        logger.debug(
            f"List custom knowledge bases custom={custom}, pendings={pendings}"
        )

        if not client:
            client = get_es_client()
        conditions = []
        if pendings:
            conditions.append({"terms": {"status": ["PENDING", "PROCESSING"]}})
        else:
            conditions.append({"terms": {"status": ["COMPLETED", "ERROR"]}})
        if custom:
            conditions.append({"terms": {"created_by": ["API"]}})
        
        if conditions:
            query = {
                "bool": {
                    "must": conditions,
                }
            }
        else:
            query = None
        
        results = client.search(
            index=settings.metadata_index_name, query=query, filter_path="hits.hits"
        )
        
        for r in results["hits"]["hits"]:
            kb = r["_source"]
            kb["_id"] = r["_id"]
            kb["is_custom"] = r["_source"].get("created_by") == "API"

            yield kb

    except Exception as e:
        logger.exception(e)
        logger.warn("Failed to list custom knowledge bases.")


def create_dataset_index(index_name):
    try:
        logger.debug(f"Craete dataset index. index={index_name}")
        client = get_es_client()
        exists = client.indices.exists_alias(name=index_name)
        if not exists:
            client.indices.create(
                index=f"{index_name}-000001",
                body={
                    "aliases": {index_name: {"is_write_index": True}},
                },
            )
        else:
            logger.debug(f"Index already exists. index={index_name}")
    except BadRequestError as e:
        if e.error == "resource_already_exists_exception":
            logger.debug(e.message)
        else:
            logger.exception(e)
            logger.warn("Failed to create dataset index.")


def get_mapping_for_clinical_guidelines_specialties():
    return {
        "settings": {"number_of_shards": 1, "number_of_replicas": 1},
        "mappings": {
            "dynamic": "true",
            "properties": {
                "sections": {
                    "type": "nested",
                    "dynamic": "true",
                    "properties": {
                        "heading": {
                            "type": "text",
                            "fields": {
                                "keyword": {"type": "keyword", "ignore_above": 256}
                            },
                        },
                        "subsections": {
                            "type": "nested",
                            "dynamic": "true"
                        },
                    },
                }
            },
        },
    }

def get_mapping_for_semantic_scholar_full_text():
    return {
        "full_text": {
            "type": "text",
            "index": True,
            "fielddata": True
        },
        "source": {
            "type": "object",
            "enabled": False
        },
        "externalids": {
            "properties": {
                "ACL": {"type": "keyword"},
                "ArXiv": {"type": "keyword"},
                "CorpusId": {"type": "keyword"},
                "DBLP": {"type": "keyword"},
                "DOI": {"type": "keyword"},
                "MAG": {"type": "keyword"},
                "PubMed": {"type": "keyword"},
                "PubMedCentral": {"type": "keyword"},
            }
        },
        "file_path": {"type": "keyword", "index": True},
        "timestamp": {"type": "date", "format": "epoch_second", "index": True},
    }

def get_mapping_for_semantic_scholar_authors():
    return {
        "externalids": {
            "enabled": False,
            "properties": {
                "DBLP": {"type": "keyword"},
                "ORCID": {"type": "keyword"}
            }
        },
        "url": {"type": "keyword", "index": False},
        "name": {"type": "keyword", "index": True},
        "aliases": {"type": "keyword", "index": True},
        "affiliations": {"type": "text", "index": True},
        "homepage": {"type": "keyword", "index": False},
        "papercount": {"type": "integer", "index": True},
        "citationcount": {"type": "integer", "index": True},
        "h_index": {"type": "half_float", "index": True},
        "file_path": {"type": "keyword", "index": True},
        "timestamp": {"type": "date", "format": "epoch_second", "index": True},
    }

def get_mapping_for_semantic_scholar_citations():
    return {
        "citedcorpusid": {"type": "keyword", "index": True},
        "citingcorpusid": {"type": "keyword", "index": True},
        "contexts": {"type": "text", "index": False},
        "intents": {"type": "object", "enabled": False},
        "isinfluential": {"type": "boolean", "index": False}
    }

def get_mapping_for_jsl_article_kb():
    return {
        "meta": {
            "enabled": False,
            "properties": {
                "pub_date": {"type": "date"},
                "url": {"type": "keyword"},
            },
        },
        "alternative_article_ids": {
            "properties": {
                "idtype": {"type": "keyword"},
                "value": {"type": "keyword"},
            },
        },
        "authors": {
            "properties": {
                "name": {"type": "keyword", "index": True},
                "affiliations": {"type": "text", "index": True}
            },
        },
        "journal_info": {
            "properties": {
                "fulljournalname": {"type": "text", "index": True},
                "issn": {"type": "keyword"},
                "sjr": {
                    "type": "half_float",
                    "index": True,
                },
                "h_index": {"type": "half_float", "index": True},
            }
        },
        "title": {"type": "text", "index": True},
        "summary": {"type": "text", "index": True, "fielddata": True},
        "article_types":  {
            "type": "keyword",
            "index": True,
            "ignore_above": 128,
        },
        "languages": {"type": "text", "index": True},
        "date": {
            "type": "date",
            "format": "yyyy-mm-dd"
        },
        "section_title": {"type": "text", "index": True},
        "section_type": {
            "type": "keyword",
            "index": True,
            "ignore_above": 64,
        },
        "species": {
            "type": "keyword",
            "index": True,
            "ignore_above": 128,
        },
    }

def get_base_mapping():
    return {
        "embedding": {
            "type": "dense_vector",
            "dims": get_embedding_dims(settings.embedding),
            "index": True,
            "similarity": "cosine",
        },
        "text": {
            "type": "text",
            "index": True,
            "fielddata": True
        },
        "embed_text": {
            "type": "text",
            "index": False,
        },
        "timestamp": {"type": "date", "format": "epoch_second", "index": True},
        "year": {"type": "date", "format": "yyyy", "index": True},
        "file_path": {"type": "keyword", "index": True},
        "page_index": {"type": "integer", "index": True},
        "start_index": {"type": "integer", "index": True},
        "start_doc_index": {"type": "integer", "index": True},
        "meta": {"enabled": True},
    }


def create_dataset_template(index_name, is_jsl_article=False):
    try:
        logger.debug(f"Craete dataset template. index={index_name}")
        if index_name.endswith("semanticscholar-authors"):
            mapping = get_mapping_for_semantic_scholar_authors()
        elif index_name.endswith("semanticscholar-citations"):
            mapping = get_mapping_for_semantic_scholar_citations()
        elif index_name.endswith("semanticscholar-full-text"):
            mapping = get_mapping_for_semantic_scholar_full_text()
        elif index_name.endswith("semanticscholar-abstract-missing"):
            base_mapping = get_base_mapping()
            mapping = {
                "year": base_mapping["year"],
                "file_path": base_mapping["file_path"],
                "timestamp": base_mapping["timestamp"],
                **get_mapping_for_jsl_article_kb(),
            }
        elif index_name.endswith("full-text") and is_jsl_article:
            base_mapping = get_base_mapping()
            mapping = {
                "year": base_mapping["year"],
                "file_path": base_mapping["file_path"],
                "timestamp": base_mapping["timestamp"],
                "full_text": {
                    "type": "text",
                    "index": True,
                    "fielddata": True
                },
                **get_mapping_for_jsl_article_kb(),
            }
        else:
            mapping = get_base_mapping()
            if is_jsl_article:
                mapping.update(get_mapping_for_jsl_article_kb())

        client = get_es_client()
        client.indices.put_index_template(
            name=f"{index_name}-template",
            index_patterns=[f"{index_name}-*"],
            priority=1,
            template={
                "aliases": {
                    "datasets-data": {"is_write_index": False},
                },
                "settings": {
                    "number_of_replicas": settings.elastic_number_of_replicas,
                    "number_of_shards": settings.elastic_number_of_shards,
                    "refresh_interval": "-1",
                    "analysis": {
                        "analyzer": {
                            "default": {
                                "type": "standard",
                            }
                        }
                    },
                },
                "mappings": {"properties": mapping},
            },
        )
    except BadRequestError as e:
        if e.error == "resource_already_exists_exception":
            logger.debug(e.message)
        else:
            logger.exception(e)
            logger.warn("Failed to create dataset template.")


def scale_index_shards_if_neccesary(index_name, force=False):
    logger.debug(f"Check if scaling needed. index={index_name}")
    client = get_es_client()
    all_stats = client.indices.stats(index=f"{index_name}-*")
    indexes = []
    total_size = 0
    number_of_shards = 0
    for index_name, stats in all_stats["indices"].items():
        indexes.append(index_name)
        size_in_gb = stats["total"]["store"]["size_in_bytes"] / (
            1024 ** 3
        )  # Convert bytes to GB
        total_size += size_in_gb
        number_of_shards += stats["total"]["shard_stats"]["total_count"]
    max_size = int(settings.elastic_max_shards_size.lower().replace("g", ""))
    expected = int(((total_size // max_size) + 1) * settings.elastic_number_of_shards)
    if expected < number_of_shards or force:
        scale_index_shards(indexes=indexes, number_of_shards=expected)


def scale_index_shards(indexes, number_of_shards):
    logger.info(f"Scaling number of shards for index={indexes[0]}.")
    client = get_es_client()
    last_part = max(map(lambda index: int(index.split("-")[-1]), indexes))
    alias_name = "-".join(indexes[0].split("-")[:-1])
    new_part = last_part + 1
    new_part_name = f"{new_part:0>{6}}"
    new_index_name = f"{alias_name}-{new_part_name}"
    client.indices.create(
        index=new_index_name,
        body={"settings": {"index": {"number_of_shards": number_of_shards}}},
    )
    for index in indexes:
        client.reindex(
            body={"source": {"index": index}, "dest": {"index": new_index_name}},
            request_timeout=12 * 60 * 60,  # 12h
            wait_for_completion=True,
            refresh=True,
            conflicts="proceed",
        )
    actions = [{"remove": {"index": idx, "alias": alias_name}} for idx in indexes]
    actions.append(
        {"add": {"index": new_index_name, "alias": alias_name, "is_write_index": True}}
    )
    client.indices.update_aliases(actions=actions)
    client.indices.forcemerge(
        index=new_index_name,
        params={"max_num_segments": 1},
        request_timeout=12 * 60 * 60,
    )
    client.indices.delete(index=indexes)
    logger.info(f"Scaled successfully. index={new_index_name}")


def list_docs_for_file_path(index, file_paths):
    try:
        logger.debug(f"List docs for file paths.")
        client = get_es_client()
        length = len(file_paths)
        chunk_size = 10000
        query_size = min(length, chunk_size)
        if length < chunk_size:
            file_paths_parts = [file_paths]
        else:
            file_paths_parts = [
                file_paths[i : i + chunk_size] for i in range(0, length, chunk_size)
            ]
        results = []
        for paths in file_paths_parts:
            body = {
                "query": {"terms": {"file_path": paths}},
                "source": ["file_path"],
                "size": query_size,
            }
            res = client.search(index=index, body=body, timeout="300s")
            results += res["hits"]["hits"]
        return results
    except BadRequestError as e:
        logger.exception(e)
        logger.warn(f"Failed to list docs for file paths.")
        return []


def config_elastic_search():
    logger.debug(f"Config elastic search indexes")
    create_metadata_index()
    create_parsing_error_index()
    create_es_write_errors_index()
