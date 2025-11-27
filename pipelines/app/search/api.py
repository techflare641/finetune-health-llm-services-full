import asyncio
import json
import mimetypes
import os
import re
import traceback
from time import time
from typing import Optional
from urllib.parse import quote

from aistudio import api as aistudio_api
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from fastapi import APIRouter, Depends, FastAPI
from fastapi.responses import JSONResponse, StreamingResponse
from helpers.elastic_utils import (
    ConflictError,
    ConnectionError,
    NotFoundError,
    create_metadata_index,
    get_es_async_client,
)
from helpers.logs import logger
from helpers.settings import settings
from helpers.slm_utils import (
    check_consumer_infra,
    check_if_any_active_recoveries,
    check_producer_infra,
    compute_deltas,
    get_all_delta_records,
    get_cluster_recovery_state,
    load_latest_snapshot,
    perform_pending_hotswaps,
    perform_pending_slm_updates,
    update_all_indexes_procedure,
    update_kb_index,
    write_delta_index,
)
from meta_analysis import api as meta_analysis_api
from clinical_guidelines import api as clinical_guidelines_api
from meta_analysis.query_factory import InvalidUsageException

from .auth import check_api_key
from .document import get_document_by_id
from .drug_leaflet import query_drug_leaflets
from .models import *
from .models import GetSplitsRequest
from .utils import (
    async_get_articles_type,
    async_get_kbs_info,
    async_get_s3_file,
    async_query_embedding,
    async_scan_s3_bucket,
    get_splits,
    query_articles,
    clear_cache,
)

from embedding.embeddings import get_embedding_instance

from .validators import *

# configure elasticsearch
create_metadata_index()

app = FastAPI()
es_client = get_es_async_client()

secure_router = APIRouter(dependencies=[Depends(check_api_key)])
scheduler = AsyncIOScheduler()
scheduler.start()


@app.exception_handler(ValidationException)
async def validation_exception_handler(request, exc):
    return validation_error_to_json(request, exc)


@app.exception_handler(Exception)
async def custom_exception_handler(request, exc):
    if isinstance(exc, InvalidUsageException):
        logger.error(f"Invalid usage error in {request.url}: {exc}")
        return JSONResponse(status_code=400, content={"error": {"message": str(exc)}})
    if isinstance(exc, ConnectionError):
        logger.error("Cannot connect to ES nodes.")
        raise exc
    logger.exception(exc)
    logger.error(f"Something went wrong in {request.url}.")
    return error_response(
        "Something went wrong. Please check logs for more information.", status_code=500
    )


@app.get("/")
async def root():
    return {
        "message": "Welcome to Search APP! The endpoints here are meant to be used internally."
    }


@secure_router.get("/kb")
async def get_kbs():
    logger.debug("Get knowledge bases.")
    kbs = await async_get_kbs_info(es_client)
    res = []
    for kb in kbs:
        # skip test kbs on test envs
        if not settings.test_mode and kb["test_mode"]:
            continue
        if kb["embedding"] != settings.embedding:
            continue
        res.append(kb)
    return JSONResponse({"kbs": res})


@secure_router.get("/functions")
async def get_functions():
    logger.debug("Get functions.")
    results = await async_get_kbs_info(es_client=es_client)
    functions = set()
    for r in results:
        function = r.get("function")
        if function:
            functions.add(function)
    functions = [{"function": f, "endpoint": f"/call/{f}"} for f in functions]
    return JSONResponse({"functions": functions})


@secure_router.post("/kb/preview")
async def preview_kb(kb: PreviewKBRequest):
    total = 0
    files = []
    counts_per_type = {}
    try:
        for file_type in kb.types:
            _, first = await async_scan_s3_bucket(
                read_path=kb.path,
                file_type=file_type,
                load_batch_size=kb.max_count,
                credentials=kb.credentials,
                timeout=30,
            )
            if first:
                files += first[:10]
                total += len(first)
                counts_per_type[file_type] = len(first)
        return JSONResponse({"files": files, "total": total, "types": counts_per_type})
    except Exception as e:
        msg = str(e)
        errors = [
            "AccessDenied",
            "ExpiredToken",
            "InvalidToken",
            "InvalidAccessKeyId",
            "InvalidSecretAccessKey",
        ]
        if any(e in msg for e in errors):
            logger.exception(e)
            raise ValidationException(
                "The provided credentials is expired or not valid.", "Credentials"
            )
        raise e


@secure_router.post("/kb/{id}")
async def update_kb(id: Optional[str], kb: CreateKBRequest):
    doc = {
        "read_path": kb.path,
        "name": kb.name,
        "types": kb.types,
        "credentials": kb.credentials,
        "description": kb.description,
        "configs": {},
    }
    if kb.mode:
        doc["configs"]["mode"] = kb.mode
    if kb.function:
        doc["function"] = kb.function
    try:
        index = await es_client.get(index=settings.metadata_index_name, id=id)
        index = index["_source"]
    except NotFoundError:
        raise ValidationException(f"{id} knowledge base not found.")
    if index["created_by"] != "API":
        raise ValidationException(
            f"{index} knowledge base is created by ingestor application and cannot be updated."
        )
    await es_client.update(index=settings.metadata_index_name, id=id, doc=doc)
    clear_cache()
    await async_get_kbs_info()
    return JSONResponse({"message": f"{id} updated successfully.", "id": id})


@secure_router.post("/kb")
async def create_kb(kb: CreateKBRequest):
    timestamp = int(time())
    save_path = re.sub(r'[_\.\s/*?<>|:"\\-]', "-", kb.name)
    embedding = get_embedding_instance(embedding=settings.embedding)
    doc = {
        "read_path": kb.path,
        "name": kb.name,
        "save_path": save_path,
        "types": kb.types,
        "credentials": kb.credentials,
        "description": kb.description,
        "total_files": 0,
        "status": "PENDING",
        "created_at": timestamp,
        "function": kb.function,
        "created_by": "API",
        "embedding": embedding.name,
        "dims": embedding.dims,
        "configs": {},
    }
    if kb.mode:
        doc["configs"]["mode"] = kb.mode
    id = f"{settings.dataset_index_prefix}-{embedding.index_prefix}-{doc['save_path']}".lower()
    try:
        await es_client.create(index=settings.metadata_index_name, id=id, body=doc)
    except ConflictError:
        raise ValidationException(f"{id} knowledge base already exists.")
    clear_cache()
    await async_get_kbs_info(es_client)
    return JSONResponse({"message": f"{id} created successfully.", "id": id})


@secure_router.delete("/kb/{id}")
async def delete_kb(id: str):
    try:
        index = await es_client.get(index=settings.metadata_index_name, id=id)
        index = index["_source"]
    except NotFoundError:
        raise ValidationException(f"{id} knowledge base not found.")
    if index["created_by"] != "API":
        raise ValidationException(
            f"{id} knowledge base is created by ingestor application and cannot be deleted."
        )
    indices = await es_client.cat.indices(index=f"{id}-0*", h="index")
    for indice in indices.splitlines():
        await es_client.indices.delete(index=indice)
    await es_client.delete(index=settings.metadata_index_name, id=id)
    clear_cache()
    await async_get_kbs_info()
    return JSONResponse({"message": f"{id} deleted successfully."})


@secure_router.post("/es")
@validate_kbs
async def query_es(request: RawQueryRequest):
    logger.debug(
        f"Test ES query requested. input={request.query},size={request.top_k},type={request.request_type}"
    )
    try:
        if request.request_type == "count":
            response = await es_client.count(
                index=request.kbs,
                query=request.query,
            )
        elif request.request_type == "search":
            response = await es_client.search(
                index=request.kbs,
                query=request.query,
                timeout="60s",
                source=request.sources,
                size=request.top_k,
                from_=request.from_ or 0,
                knn=request.knn,
                collapse=request.collapse,
                track_total_hits=True,
            )
    except:
        return traceback.format_exc()
    if request.include_meta:
        return response
    if "hits" not in response:
        return []
    return response["hits"]["hits"]


@secure_router.post("/embed_texts")
async def embed_texts(input: EmbedTextsRequest):
    embeddings = await async_query_embedding(
        input.texts, embedding=input.embedding, timeout=120
    )
    return {"embeddings": embeddings}


@secure_router.get("/splits")
@validate_kbs
async def splits_document(request: GetSplitsRequest):
    logger.debug(f"get splits requested. kbs={request.kbs}")
    articles = await get_splits(es_client, request.kbs, request.ids)
    return JSONResponse({"results": articles, "kbs": request.kbs})


@secure_router.post("/query")
@validate_kbs
async def query_documents(request: KBQueryRequest):
    t = time()
    logger.debug(f"New query requested. kbs={request.kbs}")
    articles, times = await query_articles(
        client=es_client,
        kbs=request.kbs,
        query=request.query,
        top_k=request.top_k,
        knn_candidates=request.knn_candidates,
        include_meta=request.include_meta,
        threshold=request.threshold,
        from_date=request.from_date or request.since,
        to_date=request.to_date or request.until,
        ignore_unavailable=request.ignore_unavailable,
        should_boost_meta=request.should_boost_meta,
        authors=request.authors,
        journal_names=request.journal_names,
        embedding=request.embedding,
    )
    times["total"] = time() - t
    return JSONResponse({"results": articles, "kbs": request.kbs, "times": times})


@secure_router.post("/call/drugleaflets")
async def call_lookup(input: CallLookupRequest):
    kbs_info = await async_get_kbs_info(es_client=es_client)
    kb_docs = [
        kb
        for kb in kbs_info
        if kb.get("function") == "drugleaflets"
        and kb.get("embedding") == settings.embedding
    ]
    kbs = [kb["id"] for kb in kb_docs]
    if input.kbs:
        kbs = [kb for kb in kbs if kb in input.kbs]
    if len(kbs) == 0:
        raise ValidationException(
            message=f"Function drugleaflets not found!",
            kbs=input.kbs,
        )
    articles, dedup_debug_info = await query_drug_leaflets(
        client=es_client,
        indexes=kbs,
        query=input.query,
        drugs=input.drugs,
        sections=input.sections,
        threshold=input.threshold,
        size=input.top_k,
    )
    # TODO : deduplicate_debug_info field is only for testing
    return JSONResponse(
        {
            "results": articles,
            "deduplicate_debug_info": dedup_debug_info,
            "kbs": kbs,
            "items": len(articles),
        }
    )


@secure_router.get("/drugleaflets/{index}/{split_id}")
async def get_drugleaflets_doc(index: str, split_id: str):
    try:
        paragraph = await es_client.get(index=index, id=split_id)
        paragraph = paragraph["_source"]
    except NotFoundError:
        raise ValidationException(f"{split_id} document not found.")

    filename = os.path.basename(paragraph["file_path"])
    content = await async_get_s3_file(
        read_path=paragraph["file_path"],
        credentials={
            "aws_access_key_id": settings.aws_access_key_id,
            "aws_secret_access_key": settings.aws_secret_access_key,
            "aws_session_token": settings.aws_session_token,
        },
    )
    headers = {"Content-Disposition": f'attachment; filename="{filename}"'}
    media_type, _ = mimetypes.guess_type(filename) or "text/plain"
    return StreamingResponse(content, headers=headers, media_type=media_type)


@secure_router.post("/call/{function_name}")
async def call_function(function_name: str, input: CallFunctionRequest):
    times = {}
    t = time()
    logger.debug(f"Call function requested. function={function_name}")
    res = await async_get_kbs_info(es_client)
    kbs = [kb for kb in res if kb["function"] == function_name]
    if len(kbs) == 0:
        raise ValidationException(
            message=f"Function {function_name} not found!",
        )
    if input.kbs:
        kbs = [kb for kb in kbs if kb["id"] in input.kbs]
        if not kbs:
            return JSONResponse({"results": [], "kbs": []})
    nt = time()
    times["filter_kbs_by_function"] = nt - t
    t = nt
    articles, qtimes = await query_articles(
        client=es_client,
        kbs=input.kbs,
        query=input.query,
        top_k=input.top_k,
        knn_candidates=input.knn_candidates,
        include_meta=input.include_meta,
        threshold=input.threshold,
        from_date=input.from_date or input.since,
        to_date=input.to_date or input.until,
        should_boost_meta=input.should_boost_meta,
        authors=input.authors,
        journal_names=input.journal_names,
        embedding=input.embedding,
    )
    nt = time()
    times.update(qtimes)
    times["query"] = nt - t
    times["total"] = times["query"] + times["filter_kbs_by_function"]
    return JSONResponse({"results": articles, "kbs": input.kbs, "times": times})


@secure_router.get("/doc/{kb}/{id}")
async def get_doc_file(kb: str, id: str):
    try:
        index = await es_client.get(index=settings.metadata_index_name, id=kb)
        kb_info = index["_source"]
    except NotFoundError:
        raise ValidationException(f"{kb} knowledge base not found.")
    filename, doc = await get_document_by_id(es_client, kb, id, kb_info)
    headers = {"Content-Disposition": f'attachment; filename="{quote(filename)}"'}
    media_type, _ = mimetypes.guess_type(filename) or "text/plain"
    return StreamingResponse(doc, headers=headers, media_type=media_type)


@secure_router.get("/publication_types")
async def get_articles_type():
    types, kbs = await async_get_articles_type(es_client)
    return JSONResponse({"results": types, "kbs": kbs})


@secure_router.delete("/clear_cache")
async def get_functions():
    logger.debug("Delete kbs cache.")
    clear_cache()
    return JSONResponse({"ok": True})


@secure_router.get("/update-all-indexes")
async def update_all_indexes():
    await update_all_indexes_procedure()


@secure_router.get("/deltas")
async def get_deltas():
    # Load the current state of the producer indexes
    customer_kb_state = (await es_client.cat.indices(format="json")).body

    # synch the state of only delta-index
    load_success = await load_latest_snapshot(
        es_client, settings.delta_repo_name, settings.delta_index_name
    )
    # Load the latest delta-record from the delta-index
    if load_success:
        jsl_kb_state = await get_all_delta_records(client=es_client, only_indexes=False)

        (
            deltas,
            total_doc_count_delta,
            total_docs_deleted_delta,
            total_store_size_delta_str,
        ) = compute_deltas(jsl_kb_state, customer_kb_state)
        return {
            "total_doc_count_delta": total_doc_count_delta,
            "total_docs_deleted_delta": total_docs_deleted_delta,
            "total_store_size_delta_str": total_store_size_delta_str,
            "deltas": deltas,
            "customer_kb_state": customer_kb_state,
            "jsl_kb_state": jsl_kb_state,
        }
    else:
        # indexes not setup/deltas not loaded or airgap
        return {
            "total_doc_count_delta": "No data",
            "total_docs_deleted_delta": "No data",
            "total_store_size_delta_str": "No data",
            "deltas": "No data",
            "customer_kb_state": customer_kb_state,
            "jsl_kb_state": "No data",
        }


@secure_router.get("/update/{index}")
async def update_delta_index(index):
    await load_latest_snapshot(
        client=es_client, repo_name=settings.backup_repo_name, indices=index
    )


@secure_router.get("/update/hotswap_indexes")
async def hotswap_indexes():
    logger.info("Hotswapping indexes...")
    hotswaps_done = await perform_pending_hotswaps()
    logger.info(
        f"Hotswap process completed successfully. Performed Swaps = {hotswaps_done}"
    )


@secure_router.get("/is_updating")
async def is_updating():
    # get dict with key=index and value=bool which is True if index is updating, False otherwise
    return await get_cluster_recovery_state(es_client)

if settings.is_producer_env:

    @secure_router.get("/debug/execute_main_slm")
    async def execute_main_slm():
        logger.info("Executing main Backup SLM")
        await es_client.slm.execute_lifecycle(policy_id=settings.backup_policy_name)

    @secure_router.get("/debug/execute_delta_slm")
    async def execute_delta_slm():
        logger.info("Executing Delta SLM")
        await es_client.slm.execute_lifecycle(policy_id=settings.delta_policy_name)

    @secure_router.get("/debug/manual_write_delta_index")
    async def manual_write_delta_index():
        # Should be triggerd via scheduler job
        await write_delta_index()

    @secure_router.get("/debug/perform_slm_updates")
    async def slm_updates():
        # Should be triggerd via scheduler job
        await perform_pending_slm_updates()

    @secure_router.get("/debug/perform_slm_updates")
    async def manage_and_execute_slms():
        # Should be triggerd via scheduler job
        await perform_pending_slm_updates()
        await write_delta_index()
        await execute_main_slm()


@app.on_event("startup")
async def startup_event():
    if settings.is_producer_env and settings.do_backup_management:
        logger.info("Producer env, starting delta sync")
        # Check how long since last update, if we never did it, do it now, otherwise schedule it
        # this only writes the deltas, very light-weight job.
        await check_producer_infra(es_client)
        await manage_and_execute_slms()
        scheduler.add_job(manage_and_execute_slms, "interval", hours=24)
    elif settings.do_backup_management:
        logger.info("Consumer env, starting delta sync")
        await check_consumer_infra(es_client)
        await update_all_indexes()
        await hotswap_indexes()
        scheduler.add_job(update_all_indexes, "interval", hours=23)
        scheduler.add_job(hotswap_indexes, "interval", hours=24)


app.include_router(secure_router)
app.include_router(meta_analysis_api.secure_router)
app.include_router(aistudio_api.secure_router)
app.include_router(clinical_guidelines_api.secure_router)
