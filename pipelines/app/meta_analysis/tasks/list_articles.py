import time

from helpers.logs import logger
from meta_analysis.celery_config import app
from meta_analysis.connection_settings import db
from meta_analysis.db_models import MetaAnalysisReport
from meta_analysis.doc_search import divide_into_buckets, generate_docs_chunks
from meta_analysis.models import MetaAnalysisExtractionRequest
from meta_analysis.query_factory import QueryFactory
from meta_analysis.utils import publish_job_update, update_job_status
from sqlalchemy import update

from .base import BaseTask
from .extraction import extraction


@app.task(priority=0, base=BaseTask)
def list_articles(job_id, request_dict):
    start_time = int(time.time())
    logger.info(f"job started at {start_time}")
    # Convert argument to request type
    request: MetaAnalysisExtractionRequest = MetaAnalysisExtractionRequest(
        **request_dict
    )
    query_factory = QueryFactory(request)
    data_points = [d.dict() for d in request.data_points]
    filters = request.filters.dict()
    reports_map = []
    total = 0

    update_job_status(job_id=job_id, status="PROCESSING", update_times=True)

    for docs, total_size in generate_docs_chunks(
        query_factory, chunk_size=1000, page_size_only=request.page_size_only
    ):
        reports = []
        for doc in docs:
            total += 1
            ranking = doc.get("journal_info", {})
            report = MetaAnalysisReport(
                authors=[
                    f"{auth['first']} {auth['last']}"
                    if auth.get("first")
                    else auth.get("name")
                    for auth in doc.get("authors", [])
                ],
                kb_id=doc["kb"],
                doc_id=doc["id"],
                source_links=doc.get("alternative_article_ids", []),
                study_title=doc.get("title", ""),
                summary=doc.get("summary", ""),
                year=doc.get("year"),
                impact_factor=ranking.get("impact_factor"),
                h_index=ranking.get("h_index"),
                journal_name=ranking.get("fulljournalname", ""),
                job_id=job_id,
                extraction_started_at=start_time,
                data_points=data_points,
                status="IN_QUEUE",
            )
            reports.append(report)
        db.add_all(reports)
        db.commit()
        for report in reports:
            reports_map.append(
                {"report_id": report.id, "doc_id": report.doc_id, "kb_id": report.kb_id}
            )

    publish_job_update(job_id=job_id, job_status="PROCESSING", total=total)

    # Generate sub tasks
    bucket_size = 5
    for index, ids in enumerate(
        divide_into_buckets(reports_map, bucket_size=bucket_size)
    ):
        start_index = index * bucket_size
        kwargs = {
            "job_id": job_id,
            "total": total,
            "reports": ids,
            "data_points": data_points,
            "filters": filters,
            "kbs": query_factory.kbs,
            "start_time": start_time,
            "start_index": start_index,
        }
        task = extraction.apply_async(kwargs=kwargs, priority=map_priority(start_index))
        report_ids = [id["report_id"] for id in ids]
        stmt = (
            update(MetaAnalysisReport)
            .where(MetaAnalysisReport.id.in_(report_ids))
            .values(task_id=task.id)
        )
        db.execute(stmt)
        db.commit()


def map_priority(index):
    """
    Maps custom priority to Celery's 0-9 priority range with increasing bucket sizes.
    - Bucket sizes: 100, 200, 400, 800, etc.
    """
    # Initialize the bucket size and priority level
    bucket_size = 25
    priority_level = 1  # Priority 0 is reserved for listing

    # Determine the priority bucket based on increasing bucket sizes
    while index > bucket_size:
        index -= bucket_size
        bucket_size *= 2
        priority_level += 1

    # Cap the priority at 9 (Celery's maximum priority)
    return min(priority_level, 9)
