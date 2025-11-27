from time import time
from typing import List, Optional
from helpers.logs import logger
from helpers.utils import chunked_iterable
from aistudio.models import QueryMode, ArticleIdentifier
from helpers.elastic_utils import AsyncElasticsearch
from search.postproccesor import deduplicate_articles, postprocess
from search.utils import async_get_kbs_info, async_query_embedding, get_year_filter, update_kbs_to_parents, create_kb_filters_query
import re

MAX_BATCH_SIZE = 500

def is_valid_article_id(id_type: str, value: str) -> bool:
    logger.debug("Validating article ID: %s with type: %s", value, id_type)

    #Filter out IDS with invalid characters

    if not re.match(r"^[A-Za-z0-9()./:;_-]+$", value):
        logger.debug("FAILED: Article ID '%s' contains invalid characters.", value)
        return False 

    patterns = {
        "corpusid": r"^\d+$",
        "mag": r"^\d+$",
        "pubmed": r"^\d+$",
        "pubmedcentral": r"^\d+$",
        "doi": r"^10\.\d{4,9}/[-._;()/:A-Za-z0-9]+$", 
        "pii": r"^[A-Za-z0-9()\-]+$",
        "pmc": r"^PMC\d+$",
    }

    id_type = id_type.lower()
    if id_type not in patterns:
        logger.debug("FAILED: Unknown ID type '%s'.", id_type)
        return False  

    if re.match(patterns[id_type], value):
        logger.debug("PASSED: Article ID '%s' is valid for type '%s'.", value, id_type)
        return True
    else:
        logger.debug("FAILED: Article ID '%s' does not match the expected pattern for type '%s'.", value, id_type)
        return False

def filter_valid_article_ids(article_identifiers):
    valid_ids, invalid_ids = [], []
    for article in article_identifiers:
        (valid_ids if is_valid_article_id(article.article_id_type, article.article_id) else invalid_ids).append(article)
    return valid_ids, invalid_ids

async def perform_search(
    client: AsyncElasticsearch,
    indexes: List[str],
    vector: Optional[str],
    size: Optional[int],
    offset: Optional[int],
    knn_candidates: Optional[int] = 100,
    include_meta: Optional[bool] = True,
    threshold: Optional[float] = 0.0002,
    from_date: Optional[str] = None,
    to_date: Optional[str] = None,
    ignore_unavailable: bool = False,
    should_boost_meta: bool = False,
    query_text: Optional[str] = None,
    authors: Optional[List[str]] = None,
    journal_names: Optional[List[str]] = None,
    mode: Optional[str] = None,
    article_identifiers: Optional[List[ArticleIdentifier]] = None,
    kb_filters_query: Optional[dict] = None
):
    knn_candidates = max(knn_candidates, size)

    source = {"excludes": ["embedding"]} if include_meta else ["text", "title", "_id"]

    if mode == QueryMode.KEYWORD:
        
        query = {"multi_match": {"query": query_text, "fields": ["text"]}} if query_text else None

        logger.debug("Total article_identifiers: %d", len(article_identifiers) if article_identifiers else 0)
        logger.debug("All Article identifiers Given: %s", article_identifiers)
        

        if article_identifiers:
            id_filters = []
            batch_count = 0

            for batch in chunked_iterable(article_identifiers, MAX_BATCH_SIZE):
                batch_count += 1
                logger.debug("Processing batch %d with %d identifiers", batch_count, len(batch))

                batch_filters = [
                    {
                        "bool": {
                            "must": [
                                {"term": {"alternative_article_ids.idtype.keyword": identifier.article_id_type}},
                                {"term": {"alternative_article_ids.value.keyword": identifier.article_id}}
                            ]
                        }
                    }
                    for identifier in batch
                ]

                logger.debug("Batch %d filters: %s", batch_count, batch_filters)

                id_filters.append({"bool": {"should": batch_filters, "minimum_should_match": 1}})

                logger.debug("Query after batch %d: %s", batch_count, id_filters)

            query = (
                {"bool": {"should": id_filters, "minimum_should_match": 1}}
                if query is None else
                {"bool": {"must": [query, {"bool": {"should": id_filters, "minimum_should_match": 1}}]}}
            )

            logger.debug("Final query after processing all batches: %s", query)

        knn = None  # Disable semantic search

        logger.debug("Mode: %s", mode)
        logger.debug("Query: %s", query)

    else:
        # Default to semantic search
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
                "k": size,
                "num_candidates": knn_candidates,
                "boost": 8.0,
                "filter": filters,
            }
        else:
            knn = None
            if not query:
                query = {"function_score": {}}
            query["function_score"]["query"] = {"bool": {"must": filters}}
       
    logger.debug("Final Query: %s", query)

    response = await client.search(
        index=indexes,
        query=query,
        knn=knn,
        min_score=threshold,
        source=source,
        timeout="60s",
        from_=offset,
        size=size,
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

async def get_articles_by_ids(client, article_ids, kbs):

    """Fetch articles by their ES Doc IDs"""

    article_ids = article_ids if isinstance(article_ids, list) else [article_ids]
    kbs = kbs if isinstance(kbs, list) else [kbs]

    articles = []
    for kb in kbs:
        for i, batch in enumerate(chunked_iterable(article_ids, MAX_BATCH_SIZE), start=1):
            logger.debug(f"Processing batch {i} for KB '{kb}' with IDs: {batch}")
            
            response = await client.mget(
                index=kb,
                body={"docs": [{"_id": article_id} for article_id in batch]}
            )

            for doc in response["docs"]:
                if doc.get("found"):
                    article = {"index": kb, **{k: v for k, v in doc["_source"].items() if k != "embedding"}}
                    articles.append(article)

    return articles

async def query_articles(
    client: AsyncElasticsearch,
    kbs: List[str],
    query: Optional[str],
    size: Optional[int],
    offset: Optional[int],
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
    mode: Optional[str] = None,
    article_identifiers: Optional[List[ArticleIdentifier]] = None,
    include_abstract_missing_articles: bool = False
):

    kbs, kb_parent_map = update_kbs_to_parents(kbs, include_abstract_missing_articles)
    kb_filters_query = create_kb_filters_query(kbs, kb_parent_map)

    times = {}
    t = time()
    nt = time()

    kbs_docs = await async_get_kbs_info(client)
    kbs_docs = [kb for kb in kbs_docs if kb["id"] in kbs]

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

    hits = await perform_search(
        client=client,
        indexes=kbs,
        vector=embed_vector,
        size=size,
        offset=offset,
        knn_candidates=knn_candidates,
        include_meta=include_meta,
        threshold=threshold,
        from_date=from_date,
        to_date=to_date,
        ignore_unavailable=ignore_unavailable,
        query_text=query if should_boost_meta else None,
        should_boost_meta=should_boost_meta,
        journal_names=journal_names,
        authors=authors,
        mode=mode,
        article_identifiers=article_identifiers,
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

    if mode == QueryMode.KEYWORD and article_identifiers:
        """If user provides article identifiers, we will find the corresponding ES article/doc IDS against each identifier"""

        matched_id_map = {
            (alt_id["idtype"], alt_id["value"]): article["id"]
            for article in articles
            for alt_id in article.get("alternative_article_ids", [])
        }

        valid_ids, invalid_ids = filter_valid_article_ids(article_identifiers)

        unmatched_ids = [
            identifier for identifier in article_identifiers
            if (identifier.article_id_type, identifier.article_id) not in matched_id_map
            and identifier not in invalid_ids
        ]

        article_map = {}

        for identifier in valid_ids:
            key = (identifier.article_id_type, identifier.article_id)
            if key in matched_id_map:
                doc_id = matched_id_map[key]
                if doc_id not in article_map:
                    article_map[doc_id] = {
                        "id": doc_id,
                        "article_identifiers": [], 
                        "kbs": kbs,
                    }
                article_map[doc_id]["article_identifiers"].append({
                    "type": identifier.article_id_type,
                    "value": identifier.article_id,
                })

        response = {"found_articles": list(article_map.values())}

        for key, ids in [("invalid_ids", invalid_ids), ("unmatched_ids", unmatched_ids)]:
            if ids:
                response[key] = [{"article_id": id.article_id, "article_id_type": id.article_id_type} for id in ids]

        return response, times

    return articles, times
