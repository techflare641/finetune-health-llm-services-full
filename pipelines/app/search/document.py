import json
import os
from io import StringIO

import sentry_sdk
from helpers.elastic_utils import AsyncElasticsearch, NotFoundError
from helpers.logs import logger
from helpers.settings import settings
from search.utils import async_check_s3_file_exists, async_get_s3_file
from search.validators import ValidationException


async def fetch_file_from_s3(kb_info, path):
    if kb_info["created_by"] == "API" and kb_info["credentials"]:
        content = await async_get_s3_file(
            read_path=path, credentials=kb_info["credentials"]
        )
    elif kb_info["created_by"]:
        content = await async_get_s3_file(
            read_path=path,
            credentials={
                "aws_access_key_id": settings.aws_access_key_id,
                "aws_secret_access_key": settings.aws_secret_access_key,
                "aws_session_token": settings.aws_session_token,
            },
        )
    else:
        raise ValidationException(
            f"{kb_info['name']} knowledge base is not created by ingestor application and its document can not be fetched."
        )
    return content


async def check_file_exists_in_s3(kb_info, path):
    if kb_info["created_by"] == "API":
        content = await async_check_s3_file_exists(
            read_path=path, credentials=kb_info["credentials"]
        )
    elif kb_info["created_by"]:
        content = await async_check_s3_file_exists(
            read_path=path,
            credentials={
                "aws_access_key_id": settings.aws_access_key_id,
                "aws_secret_access_key": settings.aws_secret_access_key,
                "aws_session_token": settings.aws_session_token,
            },
        )
    else:
        raise ValidationException(
            f"{kb_info['name']} knowledge base is not created by ingestor application and its document can not be checked."
        )
    return content


async def fetch_file_content(kb_info, path):
    if path.startswith("s3"):
        content = await fetch_file_from_s3(kb_info, path)
    elif os.path.exists(path):
        if any(path.endswith(f".{ext}") for ext in ["txt", "md"]):
            with open(path, "r") as f:
                content = f.read()
        else:
            with open(path, "rb") as f:
                content = f.read()
    else:
        raise ValidationException(
            f"Only s3 documents can be fetched in current version."
        )
    return content


async def get_document_by_id(
    client: AsyncElasticsearch, kb: str, id: str, kb_info: dict
):
    try:
        paragraph = await client.get(index=kb, id=id)
        paragraph = paragraph["_source"]
    except NotFoundError:
        raise ValidationException(f"{id} document not found.")

    filename = os.path.basename(paragraph["file_path"])
    doc = None
    try:
        file_path = paragraph["file_path"]
        if filename.endswith(".json"):
            txt_file_path = file_path.replace("JSON", "TXT").replace(".json", ".txt")
            txt_file_available = await check_file_exists_in_s3(kb_info, txt_file_path)

            if txt_file_available:
                doc = await fetch_file_from_s3(kb_info, txt_file_path)
                filename = os.path.basename(txt_file_path)
            else:
                content = await fetch_file_from_s3(kb_info, file_path)
                data = json.loads(content.read())
                if "splits" in data:
                    splits = [
                        s["text"] for s in data["splits"] if len(s["text"].strip()) > 0
                    ]
                else:
                    splits = [s["text"] for s in data]
                doc = StringIO("\n".join(splits))
                title = paragraph.get("meta", {}).get("title")
                if title:
                    filename = title + ".txt"
                else:
                    filename = filename.replace(".json", ".txt")
        elif any(file_path.endswith(f".{ext}") for ext in ["pdf", "txt"]):
            doc = await fetch_file_from_s3(kb_info, file_path)
        elif file_path.endswith(".xml"):
            full_text_index_name = "-".join(
                [kb.split("-")[0], *kb.split("-")[2:], "full-text"]
            )
            article_id = paragraph["article_id"]
            # get the full_text from its PMC version if available for pubmed kb
            if "pubmed" in kb:
                article_id = next(
                    (
                        id["value"]
                        for id in paragraph["alternative_article_ids"]
                        if id["idtype"] == "pmc"
                    ),
                    None,
                )
            try:
                if not article_id:
                    doc = StringIO(paragraph["text"])
                else:
                    res = await client.search(
                        index=full_text_index_name,
                        query={"match": {"article_id": article_id}},
                    )
                    hits = res["hits"]["hits"]
                    if not hits:
                        doc = StringIO(paragraph["text"])
                    else:
                        full_text = hits[0]["_source"]["full_text"]
                        doc = StringIO(full_text)
            except NotFoundError:
                raise ValidationException(f"{full_text_index_name} index not found.")
            filename = os.path.splitext(filename)[0] + ".txt"
        else:
            text = ""
            try:
                res = await client.search(
                    index=kb,
                    query={"match": {"file_path": file_path}},
                    sort=[
                        {"start_doc_index": {"order": "asc"}},
                        {"start_index": {"order": "asc"}},
                    ],
                )
                for hit in res["hits"]["hits"]:
                    text += hit["_source"]["text"] + "\n"
                doc = StringIO(text)
            except NotFoundError:
                raise ValidationException(f"{kb} knowledge base not found.")
            filename = os.path.splitext(filename)[0] + ".txt"
        if not doc:
            raise ValueError("No content found for the requested file.")
    except Exception as e:
        logger.exception(e)
        sentry_sdk.capture_exception(e)
        doc = StringIO(paragraph.get("text", ""))
        filename = filename.replace(".json", ".txt")
    return filename, doc
