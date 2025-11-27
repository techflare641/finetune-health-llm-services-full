from elasticsearch import AsyncElasticsearch
from helpers.elastic_utils import get_es_async_client, get_es_client
from search.postproccesor import deduplicate_articles, postprocess
import re
from .query_factory import QueryFactory
from helpers.logs import logger
from typing import List, Dict, Any
from helpers.utils import chunked_iterable

MIN_WORD_IN_TEXT = 150
DOCS_COUNT_LIMIT = 10000
MAX_BATCH_SIZE = 500

RETRIEVE_FIELDS = [
    "year",
    "text",
    "article_types",
    "file_path",
    "title",
    "journal_info",
    "alternative_article_ids",
    "article_quality_indicators",
    "authors",
    "meta",
    "timestamp",
    "summary", 
    "sources", 
    "added_from"
]


async def fetch_docs_by_id(
    client: AsyncElasticsearch, kbs: List[str], doc_ids: List[str]
) -> Dict[str, Any]:

    kbs = kbs if isinstance(kbs, list) else [kbs]
    doc_ids = doc_ids if isinstance(doc_ids, list) else [doc_ids]

    all_hits = []

    for batch_num, doc_batch in enumerate(
        chunked_iterable(doc_ids, MAX_BATCH_SIZE), start=1
    ):
        logger.info(
            "Processing batch %d with %d document IDs.", batch_num, len(doc_batch)
        )
        query = {"ids": {"values": doc_batch}}

        try:
            response = await client.search(index=kbs, query=query, size=len(doc_batch))
            batch_hits = response.get("hits", {}).get("hits", [])
            all_hits.extend(batch_hits)

            logger.info("Batch %d retrieved %d results.", batch_num, len(batch_hits))
        except Exception as e:
            logger.error("Error fetching batch %d: %s", batch_num, str(e))

    logger.info("Total documents retrieved: %d", len(all_hits))
    return {"hits": all_hits}


def is_valid_article_id(id_type: str, value: str) -> bool:
    logger.debug("Validating article ID: %s with type: %s", value, id_type)

    if not re.match(r"^[A-Za-z0-9()./:;_-]+$", value):
        logger.debug("FAILED: Article ID '%s' contains invalid characters.", value)
        return False

    patterns = {
        "corpusid": r"^\d+$",
        "mag": r"^\d+$",
        "pubmed": r"^\d+$",
        "pubmedcentral": r"^\d+$",
        "doi": r"^10\.\d{4,9}/[-._;()/:A-Za-z0-9]+$",
        "pii": r"^[A-Za-z0-9()-]+$",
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
        logger.debug(
            "FAILED: Article ID '%s' does not match the expected pattern for type '%s'.",
            value,
            id_type,
        )
        return False


def filter_valid_article_ids(article_identifiers):
    valid_ids, invalid_ids = [], []
    for article in article_identifiers:
        (
            valid_ids
            if is_valid_article_id(article.article_id_type, article.article_id)
            else invalid_ids
        ).append(article)
    return valid_ids, invalid_ids


def count_docs(query_factory: QueryFactory):
    client = get_es_client()
    response = client.count(
        index=query_factory.kbs,
        query=query_factory.search_terms_query,
        ignore_unavailable=True,
    )
    return response["count"]


def generate_docs_chunks(
    query_factory: QueryFactory, chunk_size=None, page_size_only=False
):
    client = get_es_client()

    if page_size_only:
        chunk_size = query_factory.page_size

    total_docs = 0

    scroll = client.search(
        index=query_factory.kbs,
        query=query_factory.search_terms_query,
        source=RETRIEVE_FIELDS,
        sort=query_factory.sort,
        timeout="60s",
        scroll="1m",
        size=chunk_size,
    )
    scroll_id = scroll["_scroll_id"]

    # Create a progress bar with tqdm
    while True:
        # Fetch the next batch of documents
        docs = scroll["hits"]["hits"]
        if not docs:
            break  # Exit when no more documents
        # Filter irrelevnt sections
        total_docs += len(docs)
        docs = deduplicate_articles(postprocess(scroll["hits"]))
        yield docs, scroll["hits"]["total"]["value"]
        if total_docs > DOCS_COUNT_LIMIT:
            break  # limit process to 10000 documents
        if page_size_only:
            break

        # Fetch the next batch of documents
        scroll = client.scroll(scroll_id=scroll_id, scroll="1m")
        scroll_id = scroll["_scroll_id"]


async def retrieve(client: AsyncElasticsearch, query_factory: QueryFactory):
    prepared_results = []
    page_size = query_factory.page_size
    page_number = query_factory.page_number
    total_hits = 0
    has_next = False
    while True:
        # Calculate the starting point
        start_from = page_number * page_size
        response = await client.search(
            index=query_factory.kbs,
            query=query_factory.search_terms_query,
            source=["_id", "source_links", "alternative_article_ids", "summary", "sources", "added_from"]
            if query_factory.article_identifiers
            else RETRIEVE_FIELDS,
            sort=query_factory.sort,
            timeout="60s",
            size=page_size,
            from_=start_from,
        )
        hits = response.get("hits", {})
        if not hits.get("hits"):
            break
        total_hits = response["hits"]["total"]["value"]
        has_next = (start_from + page_size) < total_hits

        if query_factory.article_identifiers:
            logger.debug("Article Identifiers: %s", query_factory.article_identifiers)
            valid_ids, invalid_ids = filter_valid_article_ids(
                query_factory.article_identifiers
            )

            matched_ids = set()
            doc_matched_ids = {}
            user_provided_ids = {
                (identifier.article_id_type.lower(), identifier.article_id)
                for identifier in query_factory.article_identifiers
            }

            for doc in hits["hits"]:
                source = doc.get("_source", {})
                doc_id = doc["_id"]
                doc_matched_ids[doc_id] = set()

                for field in ["source_links", "alternative_article_ids"]:
                    if field in source:
                        for id_obj in source[field]:
                            idtype = id_obj.get("idtype")
                            value = id_obj.get("value")

                            if idtype and value:
                                id_pair = (idtype.lower(), value)

                                if id_pair in user_provided_ids:
                                    matched_ids.add(id_pair)
                                    doc_matched_ids[doc_id].add(id_pair)

            unmatched_ids = [
                identifier
                for identifier in query_factory.article_identifiers
                if (identifier.article_id_type.lower(), identifier.article_id)
                not in matched_ids
                and identifier not in invalid_ids
            ]

            for doc in hits["hits"]:
                prepared_results.append(
                    {
                        "id": doc["_id"],
                        "kb": query_factory.kbs,
                        "article_identifier": list(doc_matched_ids.get(doc["_id"], [])),
                        "summary": doc.get("_source", {}).get("summary", "")

                    }
                )

            prepared_results.extend(
                [{"invalid_ids": invalid_ids}, {"unmatched_ids": unmatched_ids}]
            )

        else:
            # Process full documents
            for doc in deduplicate_articles(postprocess(hits)):
                journal_ranking = doc.get("journal_ranking")
                journal_info = doc.get("journal_info")
                fulljournalname = None
                if journal_ranking:
                    fulljournalname = journal_ranking.get("fulljournalname")
                if journal_info and not fulljournalname:
                    fulljournalname = journal_info.get("fulljournalname")
                if journal_info and not journal_ranking.get("sjr_quartile"): 
                    journal_ranking["sjr_quartile"] = journal_info.get("sjr")

                prepared_results.append(
                    {
                        "authors": [auth["name"] for auth in doc.get("authors", [])],
                        "id": doc["id"],
                        "source_links": doc.get("alternative_article_ids", []),
                        "study_title": doc.get("title", ""),
                        "year": doc.get("year", ""),
                        "journal_ranking": journal_ranking,
                        "article_quality_indicators": doc.get(
                            "article_quality_indicators"
                        ),
                        "publication_type": doc.get("article_types"),
                        "text": doc.get("text", ""),
                        "is_public_article": doc["is_public_article"],
                        "fulljournalname": fulljournalname,
                        "kb": doc["kb"],
                        "doc_link": f"/doc/{doc['kb']}/{doc['id']}",
                        "url": doc.get("meta", {}).get("url"),
                        "summary": doc.get("summary", ""), 
                        "sources": doc.get("sources", []), 
                        "added_from": doc.get("added_from", [])
                    }
                )
        if len(prepared_results) >= query_factory.page_size or not has_next:
            break
        # Move to the next page
        page_number += 1
    return {
        "total_hits": total_hits if has_next else len(prepared_results),
        "page_count": total_hits // page_size,
        "page_number": page_number,
        "has_next": has_next,
        "docs": prepared_results,
    }


def find_docs(kbs, ids):
    client = get_es_client()
    response = client.search(
        index=kbs,
        query={"terms": {"_id": ids}},
        source=RETRIEVE_FIELDS,
        size=1000,
    )
    return response["hits"]["hits"]


async def async_find_docs(kbs, ids):
    client = get_es_async_client()
    try:
        for _ids in divide_into_buckets(ids):
            response = await client.search(
                index=kbs,
                query={"terms": {"_id": _ids}},
                source=RETRIEVE_FIELDS,
                sort=[{"year": {"order": "asc"}}],
                size=1000,
            )
            hits = response["hits"]["hits"]
            yield hits
    finally:
        await client.close()


def divide_into_buckets(id_list, bucket_size=1000):
    return [id_list[i : i + bucket_size] for i in range(0, len(id_list), bucket_size)]
