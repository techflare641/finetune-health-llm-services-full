import base64
import io
import json
import time
import os
import pandas as pd
from helpers.logs import logger
from meta_analysis.celery_config import DEAFAULT_QUEUE_NAME
from meta_analysis.celery_config import app as celery_app
from meta_analysis.connection_settings import UPDATES_CHANNEL, db, redis_connection
from meta_analysis.db_models import MetaAnalysisJob, MetaAnalysisReport
from redis.exceptions import ConnectionError
from search.postproccesor import postprocess
from sqlalchemy import asc, desc, func, select, update
from alembic import command
from alembic.config import Config
from alembic.util.exc import CommandError


async def apply_migrations(engine):
    """
    Apply any pending database migrations.
    """
    try:
        alembic_cfg = Config(os.path.join(os.path.dirname(__file__), "alembic.ini"))
        alembic_location = os.path.join(os.path.dirname(__file__), "alembic")
        alembic_cfg.set_main_option("script_location", alembic_location)
        
        async with engine.begin() as conn:
            logger.info("Applying any pending migrations...")
            await conn.run_sync(lambda sync_conn: command.upgrade(alembic_cfg, "head"))
            logger.info("Database migrations are up to date")
    except CommandError as e:
        logger.error(f"Migration error: {str(e)}")
        raise
    except Exception as e:
        logger.error(f"Unexpected error during migration: {str(e)}")
        raise


def get_jobs_from_tasks(inspect):
    job_ids = set()
    if not inspect:
        return job_ids
    for tasks in inspect.values():
        for task in tasks:
            if "job_id" in task.get("kwargs", {}):
                job_ids.add(task["kwargs"]["job_id"])
    return job_ids


def get_jobs_in_queue():
    job_ids = set()
    queue_pattern = f"{DEAFAULT_QUEUE_NAME[:-1]}*"
    queues = redis_connection.keys(queue_pattern)
    for q in queues:
        tasks = redis_connection.lrange(q, 0, -1)
        if tasks:
            for task in tasks:
                try:
                    j = json.loads(task)
                    body = json.loads(base64.b64decode(j["body"]))
                    job_ids.add(body[1]["job_id"])
                except Exception as e:
                    logger.exception(e)
    return job_ids


def get_all_jobs(run_id_prefix=None, single_list=False):
    """
    :param run_id_prefix: when passed, it will look for jobs with run_id_prefix
    :param single_list: if True returns a list of combined job_ids, otherwise dictionary
    :param break_early: if True returns the first match without iterating via entire list
    :return: a dict of queued and running jobs or a list of combination of those
    """
    # Get worker inspection object
    inspector = celery_app.control.inspect()
    try:
        running_job_ids = get_jobs_from_tasks(inspector.active())
    except ConnectionError:
        logger.warning("Unable to inspect celery workers.")
        running_job_ids = set()
    queued_job_ids = get_jobs_in_queue() - running_job_ids
    jobs = {
        "running_job_ids": list(running_job_ids),
        "queued_job_ids": list(queued_job_ids),
    }
    if run_id_prefix:
        for key, tasks in jobs.items():
            jobs[key] = [k for k in tasks if k.startswith(run_id_prefix)]
    if single_list:
        result = []
        for key, tasks in jobs.items():
            result += tasks
        return result
    return jobs


async def cancel_all_jobs(db):
    # Revoke all tasks
    celery_app.control.purge()

    # Additionally, you might want to terminate running tasks
    i = celery_app.control.inspect()
    active_tasks = i.active()
    if active_tasks:
        for worker in active_tasks:
            for task in active_tasks[worker]:
                celery_app.control.revoke(task["id"], terminate=True, signal="SIGKILL")
    stmt = (
        update(MetaAnalysisReport)
        .where(MetaAnalysisReport.status == "IN_QUEUE")
        .values(status="STOPPED")
    )
    await db.execute(stmt)
    await db.commit()
    stmt = (
        update(MetaAnalysisJob)
        .where(MetaAnalysisJob.status.in_(["IN_QUEUE", "PROCESSING"]))
        .values(status="STOPPED")
    )
    await db.execute(stmt)
    await db.commit()
    logger.info("All meta analysis jobs canceled.")


async def cancel_job(db, run_id_prefix):
    query = (
        select(MetaAnalysisReport.task_id)
        .distinct(MetaAnalysisReport.task_id)
        .where(MetaAnalysisReport.job_id.ilike(f"{run_id_prefix}_%"))
    )
    found = False
    rows = await db.execute(query)
    for task_id in rows.scalars().all():
        if task_id:
            found = True
            celery_app.control.revoke(task_id, terminate=True, signal="SIGKILL")
    stmt = (
        update(MetaAnalysisReport)
        .where(MetaAnalysisReport.job_id.ilike(f"{run_id_prefix}_%"))
        .where(MetaAnalysisReport.status == "IN_QUEUE")
        .values(status="STOPPED")
    )
    await db.execute(stmt)
    await db.commit()
    stmt = (
        update(MetaAnalysisJob)
        .where(MetaAnalysisJob.run_id == run_id_prefix)
        .where(MetaAnalysisJob.status.in_(["IN_QUEUE", "PROCESSING"]))
        .values(status="STOPPED")
    )
    await db.execute(stmt)
    await db.commit()
    logger.info(f"Meta analysis job {run_id_prefix} canceled.")
    return found


def prepare_job_id_from_run_id_query(run_id: str):
    return (
        select(MetaAnalysisJob.job_id)
        .where(MetaAnalysisJob.run_id == run_id)
        .order_by(MetaAnalysisJob.id.desc())
        .limit(1)
    )


def prepare_latest_job_query(id=None, job_id=None, run_id=None):
    query = select(MetaAnalysisJob)

    if id:
        query = query.where(MetaAnalysisJob.id == id)
    if job_id:
        query = query.where(MetaAnalysisJob.job_id == job_id)
    if run_id:
        query = query.where(MetaAnalysisJob.run_id == run_id)

    return query.order_by(MetaAnalysisJob.id.desc()).limit(1)


def prepare_latest_report_query(id=None, job_id=None, run_id=None):
    query = select(MetaAnalysisReport)

    if id:
        query = query.where(MetaAnalysisReport.id == id)
    if job_id:
        query = query.where(MetaAnalysisReport.job_id == job_id)
    if run_id:
        latest_job_query = prepare_latest_job_query(run_id=run_id)
        latest_job = latest_job_query.scalar()

        if latest_job:
            query = query.where(MetaAnalysisReport.job_id == latest_job.job_id)

    return query.order_by(MetaAnalysisReport.id.desc()).limit(1)


def prepare_jobs_count_query(id=None, job_id=None):
    query = select(func.count())
    if id:
        query = query.where(MetaAnalysisReport.id == id)
    if job_id:
        query = query.where(MetaAnalysisReport.job_id == job_id)
    else:
        raise ValueError("id or job_id should be provided.")
    return query


def prepare_last_extraction_query(run_id: str, sort=None):
    """
    Prepares a query to get all reports from last run for the specified run_id
    :param run_id: job_id or run_id
    """
    last_extraction_id = prepare_job_id_from_run_id_query(run_id)
    query = select(MetaAnalysisReport).filter(
        MetaAnalysisReport.job_id == last_extraction_id.scalar_subquery()
    )
    if sort is None:
        query = query.order_by(MetaAnalysisReport.id.asc())
    else:
        for s in sort:
            if s.asc:
                query = query.order_by(asc(s.field.value))
            else:
                query = query.order_by(desc(s.field.value))
    return query


def prepare_job_id_reports_query(job_id: str):
    query = (
        select(MetaAnalysisReport)
        .filter(MetaAnalysisReport.job_id == job_id)
        .order_by(MetaAnalysisReport.id.asc())
    )
    return query


async def generate_csv_report(db, run_id):
    # Use ORM to query and filter data
    query = prepare_last_extraction_query(run_id)
    results = await db.execute(query)
    data = results.scalars().all()
    if not data:
        return None
    # Convert to DataFrame
    df = pd.DataFrame([item.__dict__ for item in data])
    df.drop(columns=["_sa_instance_state", "id", "job_id"], inplace=True)

    # Create a CSV buffer
    csv_buffer = io.StringIO()
    df.to_csv(csv_buffer, index=False)
    csv_buffer.seek(0)
    return csv_buffer


def filter_none_recursive(data):
    """
    Recursively removes keys with None values from a dictionary or list.
    """
    if isinstance(data, dict):
        return {k: filter_none_recursive(v) for k, v in data.items() if v is not None}
    elif isinstance(data, list):
        return [filter_none_recursive(item) for item in data if item is not None]
    else:
        return data


def update_job_status(job_id, status, update_times=False):
    current_time = time.time()
    values = {"updated_at": current_time, "status": status}
    if update_times:
        if status == "IN_QUEUE":
            values["created_at"] = current_time
        elif status == "PROCESSING":
            values["started_at"] = current_time
    stmt = (
        update(MetaAnalysisJob).where(MetaAnalysisJob.job_id == job_id).values(**values)
    )
    db.rollback() # safely update error status
    db.execute(stmt)
    db.commit()


def get_job_by_id(job_id) -> MetaAnalysisJob:
    job = (
        db.execute(
            select(MetaAnalysisJob).where(MetaAnalysisJob.job_id == job_id).limit(1)
        )
        .scalars()
        .first()
    )
    return job


def publish_job_update(
    job_id,
    total=None,
    doc=None,
    result=None,
    inclusions=None,
    exclusions=None,
    status=None,
    index=None,
    job_status="PROCESSING",
):
    succeded = fails = None
    created_at = updated_at = started_at = None
    if db:
        job = get_job_by_id(job_id)
        created_at = job.created_at
        updated_at = job.updated_at
        started_at = job.started_at
        succeded, fails = get_succeded_failes_count(db, job_id)
        if isinstance(succeded, (int)) and isinstance(fails, (int)):
            if succeded + fails == total:
                job_status = "SUCCESS"
    if doc:
        doc = next(postprocess({"hits": [doc], "max_score": 1.0}))
    data = {
        "job_id": job_id,
        "doc": doc,
        "result": result,
        "inclusions": inclusions,
        "exclusions": exclusions,
        "status": status,
        "index": index,
        "meta": {
            "job_status": job_status,
            "created_at": created_at,
            "updated_at": updated_at,
            "started_at": started_at,
            "succeded": succeded,
            "fails": fails,
            "total": total,
        },
    }
    json_data = json.dumps(filter_none_recursive(data))
    redis_connection.publish(UPDATES_CHANNEL, json_data)


def parse_extraction_results(data):
    inclusions = None
    exclusions = None
    if data:
        inclusions = data.get("Inclusions", {})
        exclusions = data.get("Exclusions", {})
        if "Inclusions" in data:
            del data["Inclusions"]
        if "Exclusions" in data:
            del data["Exclusions"]
    return data, inclusions, exclusions


def get_succeded_failes_count(db, job_id):
    query = select(func.count()).filter(MetaAnalysisReport.job_id == job_id)
    succeded = db.execute(query.where(MetaAnalysisReport.status == "SUCCESS")).scalar()
    fails = db.execute(query.where(MetaAnalysisReport.status == "ERROR")).scalar()
    return succeded, fails


async def async_get_succeded_failes_count(db, job_id):
    query = select(func.count()).filter(MetaAnalysisReport.job_id == job_id)
    succeded = (
        await db.execute(query.where(MetaAnalysisReport.status == "SUCCESS"))
    ).scalar()
    fails = (
        await db.execute(query.where(MetaAnalysisReport.status == "ERROR"))
    ).scalar()
    stops = (
        await db.execute(query.where(MetaAnalysisReport.status == "STOPPED"))
    ).scalar()
    return succeded, fails, stops


async def async_get_latest_job_id_for_run_id(db, run_id: str):
    return (await db.execute(prepare_job_id_from_run_id_query(run_id=run_id))).scalar()


async def async_get_latest_run_id_status(db, run_id: str = None, job_id: str = None):
    if not job_id and not run_id:
        raise ValueError("job_id or run_id should be specified.")
    if not job_id:
        job_id = await async_get_latest_job_id_for_run_id(db=db, run_id=run_id)
    if job_id:
        job = (
            (
                await db.execute(
                    select(MetaAnalysisJob)
                    .where(MetaAnalysisJob.job_id == job_id)
                    .limit(1)
                )
            )
            .scalars()
            .first()
        )
    else:
        job = None

    if not job:
        return {
            "job_status": "NOT_FOUND",
            "processed": 0,
            "succeded": 0,
            "fails": 0,
            "stops": 0,
            "total_count": 0,
        }

    # check celery queue if last update is older than 3 min
    status = job.status
    if status in ["IN_QUEUE", "PROCESSING"] and job.updated_at < time.time() - 180:
        job_in_queue = get_all_jobs(run_id_prefix=job_id, single_list=True)
        if not job_in_queue:
            status = "ERROR"

    query = select(func.count()).where(MetaAnalysisReport.job_id == job_id)
    total_count = (await db.execute(query)).scalar()
    processed = succeded = fails = 0
    succeded, fails, stops = await async_get_succeded_failes_count(db, job_id=job_id)
    processed = succeded + fails
    return {
        "job_status": status,
        "processed": processed,
        "succeded": succeded,
        "fails": fails,
        "stops": stops,
        "total_count": total_count,
        "created_at": job.created_at,
        "started_at": job.started_at,
        "updated_at": job.updated_at,
    }
