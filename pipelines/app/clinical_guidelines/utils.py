import re
import json

from helpers.cache import DEFAULT_CACHE
from helpers.elastic_utils import get_es_async_client


async def generate_es_query(titles, age=None, gender=None):
    title_match_conditions = [
        {"match": {"title": {"query": title, "minimum_should_match": "75%"}}}
        for title in titles
    ]

    nested_match_condition = {
            "nested": {
                "path": "sections.subsections",
                "query": {
                    "bool": {
                        "should": [
                            {
                                "exists": {
                                    "field": "sections.subsections.content"
                                }
                            },
                            {
                                "exists": {
                                    "field": "sections.subsections.heading"
                                }
                            },
                            *[
                                {
                                    "multi_match": {
                                        "query": title,
                                        "fields": ["sections.subsections.content", "sections.subsections.heading"],
                                        "minimum_should_match": "75%",
                                    }
                                }
                                for title in titles
                            ]
                        ],
                        "minimum_should_match": 1,
                    }
                },
            }
        }

    query = {
        "bool": {
            "should": title_match_conditions + [nested_match_condition],
            "minimum_should_match": 1,
        }
    }

    if age is not None:
        query["bool"].setdefault("filter", []).extend(
            [
                {
                    "range": {
                        "metadata.inclusionCriteria.ageGroups.minAge": {"lte": age}
                    }
                },
                {
                    "range": {
                        "metadata.inclusionCriteria.ageGroups.maxAge": {"gte": age}
                    }
                },
            ]
        )

    if gender is not None:
        query["bool"].setdefault("filter", []).append(
            {"match": {"metadata.inclusionCriteria.gender": gender}}
        )

    return query


async def clean_results(results, return_titles_only):
    hits = results.get("hits", {}).get("hits", [])

    if return_titles_only:
        return [
            {
                "_id": hit["_id"],
                "title": hit["_source"]["title"],
                "summary": hit["_source"].get("metadata", {}).get("objectives"),
                "keywords": [
                    kw["name"]
                    for kw in hit["_source"].get("metadata", {}).get("keywords", [])
                ],
                "specialties": [
                    sp["name"]
                    for sp in hit["_source"].get("metadata", {}).get("specialties", [])
                ],
                "sections": [
                    {"heading": s["heading"], "section_id": s.get("section_id")}
                    for s in hit["_source"].get("sections", [])
                    if s.get("heading")
                ],
            }
            for hit in hits
            if "_source" in hit
        ]

    return hits


async def generate_section_query(doc_id, section_id):
    return {
        "bool": {
            "must": [
                {"term": {"_id": doc_id}},
                {
                    "nested": {
                        "path": "sections",
                        "query": {
                            "bool": {
                                "must": [
                                    {
                                        "term": {
                                            "sections.section_id.keyword": section_id
                                        }
                                    }
                                ]
                            }
                        },
                        "inner_hits": { #complete section content 
                            "size": 100
                        },
                    }
                },
            ]
        }
    }


async def extract_sections(hits):
    return [
        inner_hit["_source"]
        for hit in hits
        for inner_hit in hit.get("inner_hits", {})
        .get("sections", {})
        .get("hits", {})
        .get("hits", [])
    ]


@DEFAULT_CACHE.cache_result()
async def get_specialties_info():
    with open("clinical_guidelines/guidelines_specialities.json", "r") as f:
        data = json.load(f)
    return data

def clean_html(text):
    return re.sub(r'<[^>]+>', '', text)

async def get_documents_by_ids(kbs, ids):
    client = get_es_async_client()
    docs = await client.search(
        index=kbs,
        query={"terms": {"_id": ids}},
        size=1000,
    )

    articles = []
    for doc in docs["hits"]["hits"]:
        data = doc["_source"]
        metadata = data["metadata"]
        article = {
            "id": doc["_id"],
            "kb": doc["_index"],
            "title": metadata["title"],
            "year": int(data["published_date"][:4]),
            "meta": {
                "file_id": metadata["id"],
                "doc_link": f"/clinical-guidelines/file/{doc['_index']}/{doc['_id']}",
                "file_name": f"{metadata['title']}.pdf",
                "url": metadata["linkToFullTextGuideline"],
                "display_type": "page",
                "pubdate": data["published_date"],
            },
            "text": clean_html(metadata["objectives"]),
        }
        articles.append(article)

    return articles


async def get_guideline_by_id(kb, id):
    client = get_es_async_client()
    doc = await client.get(
        index=kb,
        id=id,
    )
    for i, section in enumerate(doc["_source"].get("sections", [])):
        if isinstance(section.get("text"), dict):
            try:
                rows = section["text"].get("rows", [])
                headers = section["text"].get("headers", [])
                for header, row in zip(headers, rows):
                    section["text"] = header + "\n" + ("\n".join(row.values())) + "\n\n"
            except:
                section["text"] = ""
        doc["_source"]["sections"][i] = section
    return doc["_source"]
