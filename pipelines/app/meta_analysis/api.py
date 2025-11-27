import time
import uuid
from typing import Optional
import json
from fastapi import APIRouter, Body, Depends, HTTPException, Query
from fastapi.responses import JSONResponse, StreamingResponse
from helpers.elastic_utils import get_es_async_client
from helpers.logs import logger
from meta_analysis.connection_settings import (
    close_connections,
    get_db,
)
from meta_analysis.db_models import MetaAnalysisJob, MetaAnalysisReport
from meta_analysis.doc_search import async_find_docs, retrieve, fetch_docs_by_id
from meta_analysis.models import (
    MetaAnalysisExtractionRequest,
    MetaAnalysisLitratureRequest,
    MetaAnalysisRequest,
    MetaAnalysisReportRequest,
    MetaAnalysisDocsByIDRequest,
    MetaAnalysisExpandRequest,
    Sort,
    SortField,
)
from meta_analysis.query_factory import QueryFactory
from meta_analysis.query_expander import QueryExpander
from meta_analysis.tasks import list_articles
from meta_analysis.utils import (
    async_get_latest_run_id_status,
    cancel_all_jobs,
    cancel_job,
    generate_csv_report,
    get_all_jobs,
    prepare_jobs_count_query,
    prepare_last_extraction_query,
    prepare_latest_job_query,
    publish_job_update,
    apply_migrations,
)
from search.auth import check_api_key
from search.postproccesor import postprocess
from search.validators import validate_kbs
from sqlalchemy import delete, func
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select

secure_router = APIRouter(dependencies=[Depends(check_api_key)])

# TO DO: Activate automatic migrations on start-up later 
# @secure_router.on_event("startup")
# async def startup():
#     engine, _ = await get_async_engine_and_session()
#     await apply_migrations(engine)


@secure_router.on_event("shutdown")
async def shutdown_event():
    close_connections()


@secure_router.get("/metaanalysis/jobs/{run_id}")
async def job_status(run_id: str, db: AsyncSession = Depends(get_db)):
    return await async_get_latest_run_id_status(db, run_id=run_id)


@secure_router.get("/metaanalysis/reports/{run_id}")
async def list_report(
    run_id: str,
    request: Optional[MetaAnalysisReportRequest] = Body(...),
    sort_field: Optional[SortField] = Query(SortField.year),
    asc: Optional[bool] = Query(True),
    page_number: int = Query(0),
    page_size: int = Query(10),
    format: str = Query(None),
    db: AsyncSession = Depends(get_db),
):
    sort = [Sort(field=sort_field, asc=asc)]
    if request:
        sort = request.sort or sort
        page_number = request.page_number or page_number
        page_size = request.page_size or page_size
        format = request.format or format

    # for downloading CSV
    if format == "CSV":
        try:
            csv_buffer = await generate_csv_report(db, run_id)
            if not csv_buffer:
                return JSONResponse(
                    {"message": "report not ready or available"}, status_code=404
                )
            response = StreamingResponse(csv_buffer, media_type="text/csv")
            response.headers["Content-Disposition"] = "attachment; filename=data.csv"
            return response
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))
    query = prepare_last_extraction_query(run_id, sort)
    total_count = (
        await db.execute(select(func.count()).select_from(query.subquery()))
    ).scalar()
    start_from = page_number * page_size
    results = await db.execute(query.offset(start_from).limit(page_size))
    reports = {}
    kbs = set()
    for result in results.scalars().all():
        if result.kb_id:
            kbs.add(result.kb_id)
        reports[result.doc_id] = {
            "job_id": result.job_id,
            "doc_id": result.doc_id,
            "kb_id": result.kb_id,
            "study_title": result.study_title,
            "year": result.year,
            "authors": result.authors,
            "source_links": result.source_links,
            "status": result.status,
            "data_points": result.data_points,
            "inclusions": result.inclusions,
            "exclusions": result.exclusions,
            "journal_name": result.journal_name,
            "summary": result.summary,
        }
    docs_scroll = async_find_docs(kbs=list(kbs), ids=list(reports.keys()))
    async for docs in docs_scroll:
        for doc in postprocess({"hits": docs, "max_score": 1.0}):
            reports[doc["id"]]["doc"] = doc
    reports = list(reports.values())
    has_next = (start_from + page_size) < total_count
    if len(reports) > 0:
        job_status = await async_get_latest_run_id_status(
            db, job_id=reports[0]["job_id"]
        )
    else:
        job_status = await async_get_latest_run_id_status(db, run_id=run_id)
    return {
        **job_status,
        "page_count": len(reports),
        "page_number": page_number,
        "has_next": has_next,
        "docs": reports,
    }


@secure_router.delete("/metaanalysis/reports/{run_id}")
async def delete_reports(run_id: str, db: AsyncSession = Depends(get_db)):
    delete_query = delete(MetaAnalysisReport).where(
        MetaAnalysisReport.job_id.ilike(f"{run_id}_%")
    )
    results = await db.execute(delete_query)
    if results and results.rowcount:
        await db.commit()
        return {"message": f"{results.rowcount} record(s) deleted"}
    return {"message": "Nothing to delete"}


@secure_router.get("/metaanalysis/jobs")
async def list_queued_running_jobs():
    return get_all_jobs()


@secure_router.delete("/metaanalysis/jobs/{run_id}")
async def delete_job(run_id: str, db: AsyncSession = Depends(get_db)):
    if await cancel_job(db, run_id):
        return {"message": f"Job {run_id} canceled."}
    return {"message": "No such job in queue or in progress"}


@secure_router.delete("/metaanalysis/jobs")
async def delete_jobs(db: AsyncSession = Depends(get_db)):
    await cancel_all_jobs(db)
    return {"message": f"All job(s) stopped"}


@secure_router.post("/metaanalysis/docs")
@validate_kbs
async def search_meta_analysis_docs(request: MetaAnalysisRequest):
    client = get_es_async_client()
    logger.debug(f"Metaanalysis query requested. kbs={request.kbs}")
    query_factory = QueryFactory(request)
    paginated_docs = await retrieve(client, query_factory)
    paginated_docs["query"] = query_factory.search_terms_query
    return paginated_docs

@secure_router.post("/metaanalysis/expand_query")
async def expand_meta_analysis_query(request: MetaAnalysisExpandRequest):
    try:
        expander = QueryExpander(request)
        expanded_query = expander.expand_query()
        return expanded_query
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))

@secure_router.post("/metaanalysis/docs_by_id")
async def search_meta_analysis_docs_by_id(request: MetaAnalysisDocsByIDRequest):
    client = get_es_async_client()
    return await fetch_docs_by_id(client, request.kbs, request.doc_ids)

@secure_router.post("/metaanalysis/jobs")
@validate_kbs
async def do_extraction(
    request: MetaAnalysisExtractionRequest, db: AsyncSession = Depends(get_db)
):
    run_id = request.meta_history_id
    # no need for too long uuid
    short_uuid = str(uuid.uuid4()).rsplit("-", 3)[0]
    job_id = f"{run_id}_{short_uuid}"

    current_time = time.time()
    job = MetaAnalysisJob(
        run_id=run_id,
        job_id=job_id,
        created_at=current_time,
        updated_at=current_time,
        status="IN_QUEUE",
        data_points=(
            json.loads(json.dumps([dp.dict() for dp in request.data_points]))
            if request.data_points
            else None
        ),
        filters=(
            json.loads(json.dumps(request.filters.dict())) if request.filters else None
        ),
    )
    db.add(job)
    await db.commit()

    list_articles.apply_async(
        kwargs={
            "job_id": job_id,
            "request_dict": request.dict(),
        }
    )
    publish_job_update(job_id=job_id, job_status="IN_QUEUE")
    return {"success": True, "run_id": job_id}


@secure_router.post("/metaanalysis/reports")
async def litrature_review_analytics(
    request: MetaAnalysisLitratureRequest, db: AsyncSession = Depends(get_db)
):
    analytics = []
    run_ids = request.ids

    jobs = {}
    for run_id in run_ids:
        job_query = prepare_latest_job_query(run_id=run_id)
        job = (await db.execute(job_query)).scalar()
        if not job:
            raise HTTPException(
                status_code=404, detail=f"No Job found for id '{run_id}'."
            )
        jobs[run_id] = job

    for run_id, job in jobs.items():
        analytic = {
            "id": run_id,
            "numberOfDataPoints": len(job.data_points) if job.data_points else 0,
            "numberOfInclusions": (
                len(job.filters.get("inclusions", [])) if job.filters else 0
            ),
            "numberOfExclusions": (
                len(job.filters.get("exclusions", [])) if job.filters else 0
            ),
            "numberOfStudies": None,
            "startedDate": int(job.started_at),
            "endDate": (
                int(job.updated_at) if job.status in ["SUCCESS", "FAILURE"] else None
            ),
        }

        jobs_count_query = prepare_jobs_count_query(job_id=job.job_id)
        jobs_count = (await db.execute(jobs_count_query)).scalar()
        analytic["numberOfStudies"] = jobs_count

        analytics.append(analytic)

    return analytics
