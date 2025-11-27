import json
import os
import re

from helpers.logs import logger
from sentry_sdk import capture_exception


def remove_symbols(text):
    cleaned_text = re.sub(r"[^a-zA-Z0-9\s]", "", text)
    return cleaned_text


def deduplicate_articles(articles):
    res = {}
    text_map = {}
    article_ids = {}

    for article in articles:
        text = article.get("text")
        timestamp = article["timestamp"]
        doc_id = article["id"]
        alternative_article_ids = article.get("alternative_article_ids", [])
        alter_ids = []

        duplicated_id = None

        if doc_id in article_ids:
            duplicated_id = doc_id
            logger.debug(f"Duplicate document id found: {duplicated_id}")

        for id in alternative_article_ids:
            alter_id = f"{id['idtype']}:{id['value']}".lower()
            if alter_id in article_ids:
                duplicated_id = article_ids[alter_id]
                logger.debug(f"Duplicate document id found: {doc_id} = {duplicated_id}")
                break
            alter_ids.append(alter_id)

        # check for exact same text with same id
        if not duplicated_id and text and text in text_map:
            duplicated_id = text_map[text]
            logger.debug(
                f"Article with duplicate text found: {doc_id} = {duplicated_id}"
            )

        if duplicated_id:
            duplicated_doc = res.get(duplicated_id)
            if duplicated_doc:
                duplicated_times = duplicated_doc.get("timestamp")
                if timestamp > duplicated_times:
                    del res[duplicated_id]
                else:
                    continue

        text_map[text] = doc_id
        article_ids[doc_id] = doc_id
        for id in alter_ids:
            article_ids[id] = doc_id

        res[doc_id] = article

    return list(res.values())


def to_number(text):
    try:
        return int(text)
    except:
        return None


def get_display_type(kbs, id):
    display = "dialog"
    if kbs and kbs.get(id):
        display = kbs[id].get("display_type", "dialog")
    return display


def postprocess(hits, kbs=None):
    if kbs:
        if isinstance(kbs, list) and all(isinstance(kb, str) for kb in kbs):
            kbs = {kb: {"id": kb} for kb in kbs}
            logger.info(f"Converted kbs to dict: {kbs}")
        else:
            kbs = {kb["id"]: kb for kb in kbs}

    max_score = float(hits.get("max_score") or 1.0)
    for d in hits["hits"]:
        kb = "-".join(d["_index"].split("-")[:-1])
        doc = d["_source"]
        meta = doc.get("meta", {})
        if not doc.get("text"):
            doc["text"] = ""
        strip_fields = ["title", "text"]
        for f in strip_fields:
            if f in doc:
                doc[f] = doc[f].strip()
        if "file_path" in doc:
            meta["file_name"] = os.path.basename(doc["file_path"])
            del doc["file_path"]
        else:
            meta["file_name"] = d["_id"]
        meta["file_id"] = d["_id"].split("_")[0]
        meta["display_type"] = get_display_type(kbs, kb)
        if meta["display_type"] == "dialog":
            meta["doc_link"] = f"/doc/{kb}/{d['_id']}"
        if "start_index" in meta:
            meta["start_index"] = to_number(meta["start_index"])
        if "page_index" in meta:
            meta["page_index"] = to_number(meta["page_index"])
        if "ocr_metadata" in meta and meta["ocr_metadata"]:
            try:
                if not isinstance(meta["ocr_metadata"], dict):
                    meta["ocr_metadata"] = json.loads(meta["ocr_metadata"])
            except Exception as e:
                logger.error("Fail to decode ocr metadata: " + str(e))
                capture_exception(e)

        if "year" not in doc or doc["year"] == "0001":
            doc["year"] = None

        if "title" in doc and "title" not in meta:
            meta["title"] = doc["title"].strip()
        if "keywords" in doc and "keywords" not in meta:
            meta["keywords"] = doc["keywords"]

        authors = []
        for author in doc.get("authors", []):
            if not author or not author.get("name"):
                continue
            name_splits = author["name"].split()
            if not len(name_splits):
                continue
            fistname_index = (
                1 if (len(name_splits) > 2 and len(name_splits[0]) <= 2) else 0
            )
            affiliations = author.get("affiliations", "")
            if isinstance(affiliations, str):
                affiliations = list(
                    filter(
                        None,
                        affiliations.replace("[", "")
                        .replace("]", "")
                        .strip()
                        .split("\n"),
                    )
                )
            authors.append(
                {
                    "name": author["name"],
                    "first": name_splits[fistname_index],
                    "last": (
                        " ".join(name_splits[fistname_index + 1 :])
                        if len(name_splits) > fistname_index + 1
                        else ""
                    ),
                    "affiliations": affiliations,
                }
            )
        meta["authors"] = authors
        meta["pubdate"] = doc.get("pub_date")
        fulljournalname = doc.get("journal_info", {}).get("fulljournalname")
        if fulljournalname:
            meta["fulljournalname"] = fulljournalname
        score = d["_score"] / max_score if d.get("_score") else 0

        yield {
            **doc,
            "id": d["_id"],
            "score": score,
            "kb": kb,
            "authors": authors,
            "journal_ranking": (
                {**doc["journal_info"], "impact_factor": doc["journal_info"].get("sjr")}
                if doc.get("journal_info")
                else None
            ),
            "is_public_article": is_public_article(d["_index"], doc),
            "sources": doc.get("sources", []),
        }


def is_public_article(kb, doc):
    if kb.endswith("semanticscholar"):
        return doc.get("is_open_access", False)
    if kb.startswith("dataset-e5-pubmed"):
        meta = doc.get("meta", {})
        for article_id in meta.get("articleids", []):
            if article_id.get("idtype", "").lower() in ["pmc_id", "pmc", "pmcid"]:
                return True
        return False
    return True
