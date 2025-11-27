import json
import mimetypes
import os
import shutil
import time
from typing import List
from urllib.parse import quote
from uuid import uuid4

from fastapi import APIRouter, Depends, File, UploadFile
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from helpers.logs import logger
from helpers.settings import settings
from search.validators import ValidationException

from .auth import get_current_user  
from .elastic_utils import *
from .ingestor import manager
from .models import (
    CreateDocQARequest,
    DeleteFilesRequest,
    DocQAQueryRequest,
    serialize_files,
)
from .agent import DocQAAgent

secure_router = APIRouter(dependencies=[Depends(get_current_user)])


@secure_router.post("/docqa")
async def create_docqa(
    input: CreateDocQARequest, user_id: str = Depends(get_current_user)
):
    client = get_es_async_client()
    timestamp = int(time.time())
    doc = {
        "save_path": str(uuid4()),
        "name": input.name,
        "description": input.description,
        "user_id": user_id,
        "created_at": timestamp,
        "embedding": settings.embedding,
        "files": [],
    }
    id = f"{settings.docqa_index_prefix}-{doc['save_path']}".lower()
    try:
        await client.indices.create(index=id)
        await client.create(index=settings.docqa_index_name, id=id, body=doc)
    except ConflictError:
        raise ValidationException(f"{id} knowledge base already exists.")
    return JSONResponse({"message": f"new DocQA session created.", "id": id})


@secure_router.post("/docqa/files/{kb}")
async def add_files(
    kb: str,
    files: List[UploadFile] = File(...),
    user_id: str = Depends(get_current_user),
):
    client = get_es_async_client()
    doc = await client.get(index=settings.docqa_index_name, id=kb)
    files_list = doc["_source"]["files"]
    if len(files_list) + len(files) > settings.docqa_file_count_limit:
        raise ValidationException(
            field="files",
            message=f"Maximum number of files reached. you can process upto {settings.docqa_file_count_limit} files.",
        )
    valid_content_types = [
        "text/plain",
        "application/json",
        "application/pdf",
        "application/msword",
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ]
    dir = os.path.join(settings.docqa_storage_path, kb)
    os.makedirs(dir, exist_ok=True)
    process_paths = []
    process_file_ids = []
    file_ids = []
    new_files = []
    file_names = []
    for file in files:
        content_type, _ = mimetypes.guess_type(file.filename.lower())
        if not content_type:
            content_type =  file.content_type
        if content_type not in valid_content_types:
            logger.debug(f"Unsupported file type: {content_type}")
            raise ValidationException(
                field="files", message=f"File {file.filename} is not supported."
            )
        if file.size > settings.docqa_max_file_size:
            raise ValidationException(
                field="files", message=f"File {file.filename} is too large."
            )
        id = str(uuid4())
        extension = (os.path.splitext(file.filename)[1]).lower()
        path = os.path.join(dir, f"{id}{extension}")
        with open(path, "wb+") as f:
            f.write(await file.read())
            new_files.append(
                {
                    "id": id,
                    "filename": file.filename,
                    "status": "PENDING",
                    "last_update": int(time.time()),
                    "path": path,
                }
            )
            process_paths.append(path)
            process_file_ids.append(id)
            file_ids.append(id)
            file_names.append(file.filename)
    files_list += new_files
    await client.update(
        index=settings.docqa_index_name, id=kb, doc={"files": files_list}
    )
    error = False
    try:
        await manager.async_process(process_file_ids, process_paths, file_names, index_name=kb)
    except Exception as e:
        error = e
    status = "FAILURE" if error else "SUCCESS"
    await async_update_files_status(kb=kb, file_ids=file_ids, status=status)
    for f in files_list:
        f["status"] = status
    if error:
        raise error
    return JSONResponse(
        {
            "message": f"New files added to DocQA session.",
            "files": serialize_files(new_files),
        }
    )


@secure_router.delete("/docqa/files/{kb}")
async def delete_files(
    kb: str, input: DeleteFilesRequest, user_id: str = Depends(get_current_user)
):
    client = get_es_async_client()
    doc = await client.get(index=settings.docqa_index_name, id=kb)
    del_files = []
    new_files = []
    for file in doc["_source"]["files"]:
        if file["id"] in input.ids:
            del_files.append(file)
        else:
            new_files.append(file)
    if len(del_files) != len(input.ids):
        ids = set(input.ids) - set(f["id"] for f in del_files)
        raise ValidationException(
            field="ids", message=f"File IDs [{' ,'.join(ids)}] are not found."
        )
    for file in del_files:
        try:
            os.remove(file["path"])
        except FileNotFoundError:
            pass
    query = {"terms": {"file_id": [f["id"] for f in del_files]}}
    await client.delete_by_query(
        index=kb,
        query=query,
        refresh=True,
    )
    await client.delete_by_query(
        index=get_documents_full_text_index(kb),
        query=query,
        refresh=True,
    )
    await client.update(
        index=settings.docqa_index_name, id=kb, doc={"files": new_files}
    )
    refresh_index(kb)
    refresh_index(get_documents_full_text_index(kb))
    return JSONResponse({"message": f"Files deleted form DocQA session successfully."})


@secure_router.delete("/docqa/{kb}")
async def delete_kb(kb: str, user_id: str = Depends(get_current_user)):
    client = get_es_async_client()
    await client.indices.delete(index=kb, ignore_unavailable=True)
    await client.indices.delete(
        index=get_documents_full_text_index(kb), ignore_unavailable=True
    )
    await client.delete(index=settings.docqa_index_name, id=kb)
    dir = os.path.join(settings.docqa_storage_path, kb)
    if os.path.exists(dir):
        shutil.rmtree(dir)
    return JSONResponse({"message": f"{kb} deleted successfully."})


@secure_router.get("/docqa/{kb}")
async def status(kb: str, user_id: str = Depends(get_current_user)):
    client = get_es_async_client()
    index = await client.get(index=settings.docqa_index_name, id=kb)
    doc = index["_source"]
    return JSONResponse(
        {
            "kb": {
                "id": index["_id"],
                "name": doc["name"],
                "user_id": doc["user_id"],
                "description": doc["description"],
                "created_at": doc["created_at"],
                "files": serialize_files(doc["files"]),
            }
        }
    )


@secure_router.get("/docqa/file/{kb}/{id}")
async def get_doc_file(kb: str, id: str, user_id: str = Depends(get_current_user)):
    client = get_es_async_client()
    try:
        index = await client.get(index=settings.docqa_index_name, id=kb)
        index = index["_source"]
    except NotFoundError:
        raise ValidationException(f"{kb} knowledge base not found.")
    if index["user_id"] != user_id:
        raise ValidationException(status_code=404, message="DocQA is not found.")

    file = next((f for f in index["files"] if f["id"] == id), None)
    if file:
        file_path = file["path"]
        id_mapping = {f["id"]: f["filename"] for f in index["files"]}
        file_id = file["id"]
        file_name = id_mapping.get(file_id, os.path.basename(file_path))
    else:
        try:
            paragraph = await client.get(index=kb, id=id)
            paragraph = paragraph["_source"]
        except NotFoundError:
            raise ValidationException(f"{id} split not found.")
        file_path = paragraph["file_path"].replace("file:", "")
        path_mapping = {
            os.path.basename(f["path"]): f["filename"] for f in index["files"]
        }
        base_name = os.path.basename(file_path)
        file_name = path_mapping.get(base_name, base_name)
        file_id = os.path.splitext(base_name)[0]

    if file_path.endswith(".doc") or file_path.endswith(".docx"):
        file_path = None

    headers = {
        "Content-Disposition": f"attachment; filename*=UTF-8''{quote(file_name)}"
    }

    # return full text if file not found.
    if not file_path or not os.path.exists(file_path):
        file_name = os.path.splitext(file_name)[0] + ".txt"
        try:
            index = await client.get(
                index=get_documents_full_text_index(kb), id=file_id
            )
            text = index["_source"]["text"]
        except NotFoundError:
            raise ValidationException(f"{kb} knowledge base not found.")
        return Response(text, headers=headers, media_type="text/plain")

    media_type, _ = mimetypes.guess_type(file_name) or "text/plain"
    return FileResponse(file_path, headers=headers, media_type=media_type)

@secure_router.post("/docqa/query/{kb}")
async def query_documents(
    input: DocQAQueryRequest, kb: str, user_id: str = Depends(get_current_user)
):
    logger.debug(f"New DocQA query requested.")
    
    query = next((m for m in reversed(input.messages) if m.role == "user"), None)
    query_index = next((i for i in range(len(input.messages)) if input.messages [len(input.messages) - 1 - i].role == "user"), len(input.messages) - 1)
    
    if not query:
        raise ValidationException("No user message found.")
    
    history = input.messages[:len(input.messages) - query_index - 1]
    
    files = get_docs(index=get_documents_full_text_index(kb))
    docs = get_docs(index=kb)
    
    def doc_index (item):
        return int(item ["_source"]["id"].split('_')[-1])
    
    docs = sorted(docs, key=doc_index)
    
    def generate():
        agent = DocQAAgent(files, docs)
        agent_answer = agent.run(query, history)
        for chunk in agent_answer:
            if chunk ["type"] == "REFERENCES":
                split_ids = chunk ["splits"]
                docs_map = {doc ["_source"]["id"]: doc for doc in docs}
                splits = [
                    {
                        "id": docs_map [id]["_source"]["id"],
                        "meta": {
                            "title": docs_map [id]["_source"]["headings"],
                            "file_id": docs_map [id]["_source"]["file_id"],
                            "file_name": docs_map [id]["_source"]["file_name_upload"],
                            "doc_link": docs_map [id]["_source"]["file_path"],
                            "page_index": docs_map [id]["_source"]["meta"].get("page_index"),
                            "coordinates": docs_map [id]["_source"]["meta"].get("prov"),
                        },
                        "text": docs_map [id]["_source"]["text"]
                    } if id in docs_map else {}
                    for id in split_ids
                ]
                chunk ["splits"] = splits
            yield json.dumps(chunk)
            
    return StreamingResponse(generate(), media_type="text/event-stream")