import time

import sentry_sdk
from helpers.logs import logger
from meta_analysis.celery_config import app
from meta_analysis.connection_settings import db
from meta_analysis.db_models import MetaAnalysisReport
from meta_analysis.doc_search import find_docs
from meta_analysis.llm_serving import LLMServing
from meta_analysis.utils import (
    get_succeded_failes_count,
    parse_extraction_results,
    publish_job_update,
    update_job_status,
)
from sqlalchemy import update

from .base import BaseTask


@app.task(bind=True, priority=1, base=BaseTask)
def extraction(
    self,
    data_points,
    filters,
    kbs,
    reports,
    job_id,
    total,
    start_index,
    start_time,
):
    priority = self.request.delivery_info.get("priority", None)
    extract_start_time = int(time.time())
    logger.info(f"extraction job started at {extract_start_time}")
    llm_serving = LLMServing()

    doc_report_map = {r["doc_id"]: r["report_id"] for r in reports}
    docs = find_docs(kbs=kbs, ids=list(doc_report_map.keys()))
    for bucket_index, doc in enumerate(docs):
        index = start_index + bucket_index
        data_points_results = inclusions = exclusions = None
        llm_response = None
        try:
            report_id = doc_report_map[doc["_id"]]
            # Process article
            # skip extraction for abstract-missing articles
            if doc["_source"].get("text"):
                llm_response = llm_serving.get_json_result(doc, data_points, filters)
                data_points_results, inclusions, exclusions = parse_extraction_results(
                    llm_response
                )
            else:
                llm_response = ""
                data_points_results = inclusions = exclusions = None
            # Update report record in DB
            stmt = (
                update(MetaAnalysisReport)
                .where(MetaAnalysisReport.id == report_id)
                .values(
                    data_points=data_points_results,
                    inclusions=inclusions,
                    exclusions=exclusions,
                    status="SUCCESS",
                )
            )
            db.execute(stmt)
            db.commit()
        except Exception as ex:
            logger.exception(ex)
            if llm_response:
                logger.error(f"error saving report to database; error={ex}")
            else:
                logger.error(
                    f"error extracting data points using llm-serving; error={ex}"
                )
            if report_id:
                stmt = (
                    update(MetaAnalysisReport)
                    .where(MetaAnalysisReport.id == report_id)
                    .values(status="ERROR")
                )
                db.execute(stmt)
                db.commit()
            publish_job_update(
                job_id=job_id,
                total=total,
                status="ERROR",
                index=index,
                doc=doc,
                result=data_points_results,
                inclusions=inclusions,
                exclusions=exclusions,
            )
            logger.info(
                f"failed doc_id={doc['_id']}",
            )
            sentry_sdk.capture_exception(ex)
            continue

        publish_job_update(
            job_id=job_id,
            total=total,
            status="SUCCESS",
            index=index,
            doc=doc,
            result=data_points_results,
            inclusions=inclusions,
            exclusions=exclusions,
        )
        logger.info(
            f"job {job_id}: {index+1}th document prrocessed out of {total} documents. priority={priority}"
        )
    end_time = int(time.time())
    logger.info(
        f"time taken for extraction job : {end_time-extract_start_time} seconds"
    )
    processeds = sum(get_succeded_failes_count(db, job_id))
    if processeds >= total:  # check if it's final task
        update_job_status(job_id=job_id, status="SUCCESS")
        publish_job_update(job_id=job_id, job_status="SUCCESS", total=total)
        logger.info(f"time taken: {end_time-start_time} seconds")
    else:
        update_job_status(job_id=job_id, status="PROCESSING")
