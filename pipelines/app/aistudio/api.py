from time import time

from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse
from helpers.elastic_utils import get_es_async_client
from helpers.logs import logger
from search.auth import check_api_key
from .models import QueryRequest, ArticleIDRequest
from .utils import query_articles, get_articles_by_ids

secure_router = APIRouter(dependencies=[Depends(check_api_key)], prefix="/aistudio")


@secure_router.post("/query")
async def query_documents(request: QueryRequest):
    t = time()
    es_client = get_es_async_client()
    logger.debug(f"New query requested. kbs={request.kbs}")
    articles, times = await query_articles(
        client=es_client,
        kbs=request.kbs,
        query=request.query,
        size=request.size,
        offset=request.offset,
        knn_candidates=request.knn_candidates,
        include_meta=request.include_meta,
        threshold=request.threshold,
        from_date=request.since,
        to_date=request.until,
        ignore_unavailable=request.ignore_unavailable,
        should_boost_meta=request.should_boost_meta,
        authors=request.authors,
        journal_names=request.journal_names,
        embedding=request.embedding,
        mode=request.mode,
        article_identifiers=request.article_identifiers,
    )
    times["total"] = time() - t
    return JSONResponse({"results": articles, "kbs": request.kbs, "times": times})


@secure_router.post("/query_by_id")
async def get_articles_by_id(request: ArticleIDRequest):
    """Get articles by Doc ID."""
    es_client = get_es_async_client()
    articles = await get_articles_by_ids(es_client, request.article_ids, request.kbs)
    return {"articles": articles}
