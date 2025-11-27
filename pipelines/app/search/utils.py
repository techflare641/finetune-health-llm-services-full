import asyncio
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from time import time
from typing import List, Optional, Union
from embedding.embeddings import get_embedding_instance
from helpers.cache import DEFAULT_CACHE
from helpers.dataloader import S3DataLoader
from helpers.elastic_utils import AsyncElasticsearch, Elasticsearch
from helpers.settings import settings
from .postproccesor import deduplicate_articles, postprocess
from helpers.logs import logger
from helpers.elastic_utils import get_es_client

embeddings = {}


def get_embedding(embedding_name=None):
    key = "default" if embedding_name is None else embedding_name
    embedding = embeddings.get(key)
    if not embedding:
        embeddings[key] = get_embedding_instance(embedding=embedding_name)
        embedding = embeddings[key]
    return embedding


async def async_query_embedding(
    query: Union[str, list[str]], timeout=10, embedding=None
):
    res = await get_embedding(embedding).async_embed(
        query, is_single=isinstance(query, str), timeout=timeout
    )
    return res


def scan_s3_bucket(
    read_path, file_type, load_batch_size=100, credentials=None, timeout=None
):
    loader = S3DataLoader(
        read_path=read_path,
        file_type=file_type,
        load_batch_size=load_batch_size,
        credentials=credentials,
    )
    return next(loader.batches(timeout=timeout), (None, None))


async def async_scan_s3_bucket(
    read_path, file_type, load_batch_size=100, credentials=None, timeout=30
):
    loop = asyncio.get_event_loop()
    with ThreadPoolExecutor() as executor:
        result = await loop.run_in_executor(
            executor,
            lambda: scan_s3_bucket(
                read_path, file_type, load_batch_size, credentials, timeout=timeout
            ),
        )
    return result


def get_s3_file(read_path, credentials=None):
    loader = S3DataLoader(
        read_path=read_path,
        credentials=credentials,
    )
    return loader.get_file(read_path)


async def async_get_s3_file(read_path, credentials=None):
    loop = asyncio.get_event_loop()
    with ThreadPoolExecutor() as executor:
        result = await loop.run_in_executor(
            executor,
            lambda: get_s3_file(read_path, credentials=credentials),
        )
    return result


def check_s3_file_exists(read_path, credentials=None):
    loader = S3DataLoader(
        read_path=read_path,
        credentials=credentials,
    )
    return loader.check_file_exists(read_path)


async def async_check_s3_file_exists(read_path, credentials=None):
    loop = asyncio.get_event_loop()
    with ThreadPoolExecutor() as executor:
        result = await loop.run_in_executor(
            executor,
            lambda: check_s3_file_exists(read_path, credentials=credentials),
        )
    return result


def get_year_filter(from_date, to_date):
    if from_date or to_date:
        if from_date:
            from_date = str(from_date)
        if to_date:
            to_date = str(to_date)
        format = (
            "YYYY"
            if any(is_year_fromat(d) for d in [from_date, to_date])
            else "strict_date"
        )
        if from_date == to_date:
            match = {"year": from_date}
            return {"match": match}
        else:
            range = {"year": {"format": format}}
            if from_date:
                range["year"]["gte"] = from_date
            if to_date:
                range["year"]["lte"] = to_date
            return {"range": range}
    else:
        return


async def knn_search(
    client: AsyncElasticsearch,
    indexes,
    vector,
    k=5,
    knn_candidates=10,
    include_meta=True,
    threshold=0.5,
    from_date=None,
    to_date=None,
    query_text=None,
    ignore_unavailable=False,
    authors: Optional[List[str]] = None,
    journal_names: Optional[List[str]] = None,
    custom_kbs: Optional[List[str]] = [],
    should_boost_meta: Optional[bool] = True,
    kb_filters_query: Optional[dict] = None
):
    # knn_candidates should be >= k
    knn_candidates = max(knn_candidates, k)

    source = {"excludes": ["embedding"]} if include_meta else ["text", "title"]

    scores = [
        {
            "exp": {
                "year": {
                    "origin": "now",
                    "scale": "365d",  # decrease scores every 365 days
                    "offset": "365d",  # max score for this year articles
                    "decay": 0.8,  # large decay for smooth score descrease
                },
            },
            "weight": 2,
        },
    ]
    if custom_kbs:
        scores.append({"filter": {"terms": {"_index": custom_kbs}}, "weight": 2})

    if query_text:
        scores += [
            {
                "filter": {
                    "match": {"title": query_text},
                },
                "weight": 2,
            }
        ]

    year_filter = get_year_filter(from_date, to_date)
    if should_boost_meta:
        query = {
            "function_score": {
                "query": year_filter if year_filter else None,
                "functions": scores,
                "max_boost": 4,
                "score_mode": "sum",  # Determines how scores from individual functions are aggregated
                "boost_mode": "multiply",  # Determines how the final score is combined with the query score
            }
        }
    else:
        query = None

    filters = []

    if authors:
        should_queries = []
        for name in authors:
            should_queries.append({"match": {"authors.name": name}})
        filters += [{"bool": {"should": should_queries}}]

    if journal_names:
        filters += [
            {
                "bool": {
                    "should": [
                        {"match": {"journal_info.fulljournalname": name}}
                        for name in journal_names
                    ]
                }
            }
        ]

    if year_filter:
        filters.append(year_filter)

    if kb_filters_query:
        filters.append(kb_filters_query)

    if vector:
        knn = {
            "field": "embedding",
            "query_vector": vector,
            "k": k,
            "num_candidates": knn_candidates,
            "boost": 8.0,
            "filter": filters,
        }
    else:
        knn = None
        if not query:
            query = {"function_score": {}}
        query["function_score"]["query"] = {"bool": {"must": filters}}

    response = await client.search(
        index=indexes,
        query=query,
        knn=knn,
        min_score=threshold,
        source=source,
        timeout="60s",
        size=k,
        ignore_unavailable=ignore_unavailable,
    )
    if "hits" not in response:
        return []
    max_score = response["hits"]["max_score"] or 1
    if knn:
        response["hits"]["max_score"] = max(
            knn["boost"], max_score
        )  # disable score normalization
    return response["hits"]


def is_year_fromat(year_str):
    if not year_str:
        return False
    pattern = r"^\d{4}$"
    return bool(re.match(pattern, year_str))


async def query_articles(
    client,
    kbs,
    query: Optional[str],
    top_k: Optional[int],
    knn_candidates: Optional[int] = 100,
    include_meta: Optional[bool] = True,
    threshold: Optional[float] = 0.0002,
    from_date: Optional[str] = None,
    to_date: Optional[str] = None,
    ignore_unavailable: bool = False,
    should_boost_meta: bool = False,
    authors: Optional[List[str]] = None,
    journal_names: Optional[List[str]] = None,
    embedding: Optional[str] = None,
):
    kbs, kb_parent_map = update_kbs_to_parents(kbs)
    kb_filters_query = create_kb_filters_query(kbs, kb_parent_map)

    times = {}
    t = time()

    kbs_docs = await async_get_kbs_info(client)
    kbs_docs = [kb for kb in kbs_docs if kb["id"] in kbs]

    custom_kbs = [kb["id"] for kb in kbs_docs if kb["is_custom"]]

    if not embedding and len(kbs_docs) > 0:
        embedding = kbs_docs[0].get("embedding")

    nt = time()
    times["get_kbs_info"] = nt - t
    t = nt

    if query:
        embed_vector = await async_query_embedding(query=query, embedding=embedding)
    else:
        embed_vector = None
    nt = time()
    times["embedding"] = nt - t
    t = nt

    hits = await knn_search(
        client=client,
        indexes=kbs,
        vector=embed_vector,
        k=top_k,
        knn_candidates=knn_candidates,
        include_meta=include_meta,
        threshold=threshold,
        from_date=from_date,
        to_date=to_date,
        ignore_unavailable=ignore_unavailable,
        query_text=query,
        journal_names=journal_names,
        authors=authors,
        custom_kbs=custom_kbs,
        should_boost_meta=should_boost_meta,
        kb_filters_query=kb_filters_query
    )

    nt = time()
    times["query"] = nt - t
    t = nt

    post_res = postprocess(
        hits,
        kbs=kbs_docs,
    )
    articles = list(
        deduplicate_articles(
            post_res,
        )
    )

    nt = time()
    times["post_process"] = nt - t
    t = nt

    return articles, times


async def get_splits(
    client,
    kbs: List[str],
    ids: List[str],
):
    kbs, _ = update_kbs_to_parents(kbs)
    
    kbs_docs = await async_get_kbs_info(client)
    if kbs: 
        kbs_docs = [kb for kb in kbs_docs if kb["id"] in kbs]
    else: 
        kbs = [kb["id"] for kb in kbs_docs]

    docs = await client.search(
        index=kbs,
        query={
            "bool": {
                "must": [
                    {"terms": {"_id": ids}}
                ]
            }
        },
        source={"excludes": ["embedding"]},
        size=1000,
    )
    articles = list(postprocess(docs["hits"], kbs=kbs_docs))
    return articles


@DEFAULT_CACHE.cache_result()
async def async_get_articles_type(es_client: AsyncElasticsearch):
    kbs = await es_client.search(
        index=settings.metadata_index_name,
        query={"term": {"function": "medical_research"}},
        size=1000,
    )
    kbs = [
        kb["_id"]
        for kb in kbs["hits"]["hits"]
        if kb["_source"]["embedding"] == settings.embedding
    ]
    response = await es_client.search(
        index=kbs,
        size=0,
        aggs={"unique_values": {"terms": {"field": "article_types", "size": 10000}}},
        ignore_unavailable=True,
    )
    unique_values = [
        bucket["key"] for bucket in response["aggregations"]["unique_values"]["buckets"]
    ]
    return unique_values, kbs


def get_kb_properties(results):
    kbs = []
    for r in results["hits"]["hits"]:
        display = r["_source"].get("display_type", "dialog")
        function = r["_source"].get("function")
        kbs.append(
            {
                "embedding": r["_source"].get("embedding"),
                "total_docs": r["_source"].get("total_docs", 0),
                "total_files": r["_source"].get("total_files", 0),
                "last_update": r["_source"].get("last_update"),
                "id": r["_id"],
                "name": r["_source"].get("name", r["_id"]),
                "is_custom": r["_source"].get("created_by") == "API",
                "status": r["_source"]["status"],
                "description": r["_source"].get("description"),
                "function": function,
                "endpoint": f"/call/{function}" if function else None,
                "display_type": display,
                "test_mode": r["_source"].get("test_mode", False),
                "parent": r["_source"].get("parent"),
                "source": r["_source"].get("source"),
                "abstract_missing_index": r["_source"].get("abstract_missing_index")
            }
        )
    return kbs

@DEFAULT_CACHE.cache_result()
async def async_get_kbs_info(es_client: AsyncElasticsearch):
    results = await es_client.search(
        index=settings.metadata_index_name, filter_path="hits.hits", size=1000
    )
    return get_kb_properties(results)


@DEFAULT_CACHE.cache_result()
def get_kbs_info(es_client: Elasticsearch):
    results = es_client.search(
        index=settings.metadata_index_name, filter_path="hits.hits", size=1000
    ) 
    return get_kb_properties(results)


def clear_cache():
    DEFAULT_CACHE.clear()

def update_kbs_to_parents(kbs, include_abstract_missing=False):
    """
    Replace all KBs with their parent KBs, and track for each parent:
    - children it represents 
    - original parents given in input KBs
    """
    try:
        kb_entries = get_kbs_info(get_es_client())
    except Exception as e:
        logger.error(f"Error fetching KB info: {e}")
        return

    logger.debug(f"include_abstract_missing: {include_abstract_missing}")
    kb_info = {
        entry["id"]: {
            "parent": entry.get("parent"),
            "abstract_missing_index": entry.get("abstract_missing_index"),
        }
        for entry in kb_entries
    }
    parent_map = {}
    updated_kbs = set()

    for kb in kbs:
        parent = kb_info.get(kb, {}).get("parent")
        target = parent or kb
        updated_kbs.add(target)

        if target not in parent_map:
            parent_map[target] = {
                "children": [],
                "originally_added": target in kbs
            }

        if kb != target: 
            parent_map[target]["children"].append(kb)
        
        abstract_missing_index = kb_info.get(kb, {}).get("abstract_missing_index")
        if include_abstract_missing and abstract_missing_index:
            updated_kbs.add(abstract_missing_index)
            parent_map[target]["abstract_missing_index"] = abstract_missing_index

    logger.info(f"Parent to children map: {parent_map}")
    logger.info(f"Updated kbs: {updated_kbs}")

    return list(updated_kbs), parent_map


def create_kb_filters_query(kbs, kb_parent_map):

    """
    1. If children kbs are given, use them as source filters. 
    2. If parent kbs were originally given, include their original base docs. 
    3. Keep track of parent index to apply corresponding filters within. 
    """

    kb_id_to_name = {kb["id"]: kb["source"] for kb in get_kbs_info(get_es_client())}
    queries = []

    for parent in kbs:
        if (mapping := kb_parent_map.get(parent)) is None:
            continue

        children = [kb_id_to_name[c] for c in mapping.get("children", []) if c in kb_id_to_name]
        originally_added = mapping["originally_added"]
        abstract_missing_index = mapping.get("abstract_missing_index")

        filters = []

        if children: 
            filters.append({"terms": {"sources.keyword": children}})

        if originally_added:
            filters.append({
                "bool": {
                    "should": [
                        {"bool": {"must_not": {"exists": {"field": "added_from"}}}},
                        {"term": {"added_from": ""}}
                    ],
                    "minimum_should_match": 1  
                }
            })

        if filters:
            logger.info(f"Parent: {parent}, Index: {parent}, AbstractMissingIndex: {abstract_missing_index}, Sources: {children}")
            queries.append(
                {
                    "bool": {
                        "filter": [
                            (
                                {"terms": {"_index": [parent, abstract_missing_index]}}
                                if abstract_missing_index
                                else {"term": {"_index": parent}}
                            ),
                            {"bool": {"should": filters, "minimum_should_match": 1}},
                        ]
                    }
                }
            )

    logger.info(f"Filter KBs Query: {queries}")

    return {"bool": {"should": queries}} if queries else None
