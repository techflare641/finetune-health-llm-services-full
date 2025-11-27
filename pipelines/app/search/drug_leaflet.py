import os
import re

from helpers.docs_deduplicator import DocumentDeduplicator
from helpers.elastic_utils import AsyncElasticsearch
from helpers.logs import logger
from helpers.settings import settings

from .utils import async_query_embedding


def get_singlur_form(term):
    singular_term = None
    if term.endswith("es"):
        singular_term = term[:-2]  # Simple case: remove 'es'
    elif term.endswith("s"):
        singular_term = term[:-1]  # Simple case: remove 's'
    return singular_term


async def get_actual_sections_from_predicted_sections(
    client: AsyncElasticsearch, predicted_sections: list
):
    actual_sections = []
    for section in predicted_sections:
        embed_vector = await async_query_embedding(query=section, embedding="bge_small_en_v1_5")
        knn = {
            "field": "embedding",
            "query_vector": embed_vector,
            "k": 5,
            "num_candidates": 1000,
        }
        response = await client.search(
            index="dataset-bgs-drugleaflet_sections",
            knn=knn,
            min_score=0.92,
            timeout="60s",
            source=["field_name"],
        )
        if "hits" in response:
            actual_sections.extend(
                [hits["_source"]["field_name"] for hits in response["hits"]["hits"]]
            )

    actual_sections = list(set(actual_sections))
    return actual_sections


async def query_drug_leaflets(
    client: AsyncElasticsearch,
    indexes: list,
    query: str,
    drugs: list,
    sections: list,
    threshold=0.5,
    size=20,
):
    # de-duplication parameters
    dedup_method = settings.dedup_method
    dedup_threshold = settings.dedup_threshold
    shingler_k = settings.shingler_k

    if sections:
        sections = await get_actual_sections_from_predicted_sections(client, sections)
    else:
        sections = []
    scores = (
        [
            {
                "filter": {
                    "match_phrase": {"section": "description"},
                },
                "weight": 1,
            }
        ]
        if "description" not in sections
        else []
    )

    scores = []

    scores += [
        {
            "filter": {
                "exists": {"field": "labels"},
            },
            "weight": 3,
        }
    ]
    if sections:
        conditions = []
        for section in sections:
            conditions.append({"match_phrase": {"section": section}})
        if len(conditions) > 0:
            scores += [
                {
                    "filter": {
                        "bool": {"should": conditions},
                    },
                    "weight": 8,
                }
            ]

    if drugs:
        scores += [
            {
                "filter": {
                    "match_phrase": {"labels": drug},
                },
                "weight": 10,
            }
            for drug in drugs
        ]

    if query:
        scores += [
            {
                "filter": {
                    "match_phrase": {"text": query},
                },
                "weight": 1,
            }
        ]

    es_query = {
        "function_score": {
            "functions": scores,
            "score_mode": "sum",
            "boost_mode": "multiply",
        }
    }

    if query:
        embed_vector = await async_query_embedding(query=query)
        knn = {
            "field": "embedding",
            "query_vector": embed_vector,
            "k": 2 * size if dedup_method else size,
            "num_candidates": 1000,
            "boost": 6,
        }
    else:
        knn = None

    response = await client.search(
        index=indexes,
        query=es_query,
        knn=knn,
        min_score=threshold,
        timeout="60s",
        size=2 * size,
        source=(
            ["text", "labels", "meta", "section", "file_path"]
            + (["embedding"] if dedup_method == "cosine_similarity" else [])
        ),
    )

    if "hits" not in response:
        return []

    articles = list(
        postprocess(response["hits"]["hits"], response["hits"].get("max_score", 1))
    )

    logger.debug(f"article count : {len(articles)}")
    doc_deduplicator = DocumentDeduplicator(articles)

    dedup_parameters = {
        "dedup_method": dedup_method,
        "dedup_threshold": dedup_threshold,
        "shingler_k": shingler_k,
    }
    logger.debug(dedup_parameters)

    if dedup_method == "minHashLSH":
        deduped_articles, dup_groups = doc_deduplicator.deduplicate_minHash_LSH(
            dedup_threshold, k=shingler_k
        )
    elif dedup_method == "cosine_similarity":
        deduped_articles, dup_groups = doc_deduplicator.deduplicate_cosine_similarity(
            dedup_threshold
        )
        for article in articles:
            del article["embedding"]
    else:
        return articles, None

    dedup_debug_info = {
        "dedup_parameters": dedup_parameters,
        "duplicates_groups": dup_groups,
    }
    # return only top {size} results
    return deduped_articles[:size], dedup_debug_info


def postprocess(docs, max_score=1):
    for d in docs:
        if not d["_source"]["text"] or len(d["_source"]["text"]) < 50:
            continue
        meta = d["_source"].get("meta", {})
        meta["file_name"] = os.path.basename(d["_source"]["file_path"])
        meta["doc_link"] = f"/drugleaflets/{d['_index']}/{d['_id']}"
        drugs = d["_source"]["labels"]
        try:
            title = next((label for label in drugs if label), None)
            if not title or len(title) > 50:
                raise ValueError("fallback to id.")
            removable_prefixes = [
                r"(IN)?ACTIVE\s+INGREDIENTS?",
                r"\(?in\s+each.*tablet\)?",
                r"DRUG\s+FACTS",
            ]
            for p in removable_prefixes:
                title = re.sub(p + r"\s*:?\s*\.*", "", title, flags=re.IGNORECASE)
        except Exception as e:
            try:
                id_splits = d["_id"].split("-")
                title = f"Drugs {id_splits[1]}-{id_splits[4]}"
            except:
                title = d["_id"].split()
        section = d["_source"]["section"]
        title += f" / {section.replace('_',' ').title()}"
        doc = {
            "id": d["_id"],
            "_score": d["_score"],
            "score": d["_score"] / max_score,
            "text": d["_source"]["text"],
            "meta": meta,
            "drugs": drugs,
            "section": section,
            "title": title,
            "kb": "-".join(d["_index"].split("-")[:-1]),
        }
        if "embedding" in d["_source"]:
            doc["embedding"] = d["_source"]["embedding"]
        yield doc
