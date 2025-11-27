import mimetypes
from urllib.parse import quote

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse
from helpers.elastic_utils import NotFoundError, get_es_async_client
from search.auth import check_api_key
from search.document import get_document_by_id

from .models import DocumentsRequest, QueryRequest, SectionRequest
from .utils import (
    clean_results,
    extract_sections,
    generate_es_query,
    generate_section_query,
    get_documents_by_ids,
    get_guideline_by_id,
    get_specialties_info,
)

secure_router = APIRouter(
    dependencies=[Depends(check_api_key)], prefix="/clinical-guidelines"
)


@secure_router.post("/query")
async def query_documents(request: QueryRequest):
    es_client = get_es_async_client()
    query = await generate_es_query(request.titles, request.age, request.gender)
    results = await es_client.search(index=request.kbs, query=query, size=request.size)
    cleaned_results = await clean_results(results, request.return_titles_only)
    return JSONResponse({"results": cleaned_results, "kbs": request.kbs})


@secure_router.post("/section")
async def query_document_section(request: SectionRequest):
    es_client = get_es_async_client()
    query = await generate_section_query(request.doc_id, request.section_id)
    results = await es_client.search(index=request.kbs, query=query)
    hits = results.get("hits", {}).get("hits", [])
    if not hits:
        raise HTTPException(status_code=404, detail="Document not found")

    sections = await extract_sections(hits)

    return {
        "doc_id": request.doc_id,
        "section_id": request.section_id,
        "content": sections or None,
    }


@secure_router.get("/specialties")
async def get_specialities():
    specialities = await get_specialties_info()
    return {"specialties": specialities}


@secure_router.get("/documents")
async def get_documents(request: DocumentsRequest):
    splits = await get_documents_by_ids(kbs=request.kbs, ids=request.ids)
    return {"results": splits, "kbs": request.kbs}


@secure_router.get("/doc/{kb}/{id}")
async def get_guideline(kb: str, id: str):
    try:
        doc = await get_guideline_by_id(kb=kb, id=id)
        return JSONResponse(
            {
                "result": doc,
                "kb": kb,
                "id": id,
            }
        )
    except NotFoundError:
        return JSONResponse(
            {
                "error": "Guideline not found.",
                "kb": kb,
                "id": id,
            },
            status_code=404,
        )


@secure_router.get("/file/{kb}/{id}")
async def get_file(kb: str, id: str):
    es_client = get_es_async_client()
    filename, doc = await get_document_by_id(
        client=es_client, kb=kb, id=id, kb_info={"created_by": "INGESTOR"}
    )
    headers = {"Content-Disposition": f'attachment; filename="{quote(filename)}"'}
    media_type, _ = mimetypes.guess_type(filename) or "text/plain"
    return StreamingResponse(doc, headers=headers, media_type=media_type)
