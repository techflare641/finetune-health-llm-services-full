import time
from datetime import datetime, timezone

import sentry_sdk
from apscheduler.executors.pool import ThreadPoolExecutor
from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger
from helpers.logs import logger
from helpers.settings import Settings
from helpers.settings import settings as BaseSettings
from helpers.utils import config_boto3_credentials
import os
import json


from .elastic_utils import (
    config_elastic_search,
    get_index_last_update,
    list_knowledge_bases,
    update_metadata_index,
)
from .ingestors import get_ingestor_for_path


def ingest_base_on_settings():
    config_boto3_credentials()
    for read_path in BaseSettings.data_paths:
        if read_path:
            ingest(read_path)

def ingest_base_on_es(pendings=False):

    settings = Settings()

    for dataset in list_knowledge_bases(custom=True, pendings=pendings):
        logger.info(f"Processing dataset: {dataset.get('name')}")

        credentials = dataset.get("credentials")
        if (
            not credentials
            or not credentials.get("aws_access_key_id")
            or not credentials.get("aws_secret_access_key")
        ):
            settings.aws_access_key_id = None
            settings.aws_secret_access_key = None
            settings.aws_session_token = None
        else:
            settings.aws_access_key_id = credentials.get("aws_access_key_id")
            settings.aws_secret_access_key = credentials.get("aws_secret_access_key")
            settings.aws_session_token = credentials.get("aws_session_token")
        config_boto3_credentials(settings)

        if dataset.get("embedding") != settings.embedding:
            logger.info(f"Skip ingesting {dataset.get('name')} because of different embedding.")
            continue
        # this option should only work on env based ingestions
        settings.force_reingest_indexes = False

        if "configs" in dataset:
            settings.configs = dataset["configs"]

        types = dataset["types"] if dataset["types"] else [None]

        index_last_update = get_index_last_update(
            dataset["_id"]
        ) or datetime.fromtimestamp(0, timezone.utc)
        
        for file_type in types:
            ingest(
                read_path=dataset["read_path"],
                save_path=dataset["save_path"],
                file_type=file_type,
                settings=settings,
                is_custom=True,
                index_last_update=index_last_update,
            )

def ingest(
    read_path,
    save_path=None,
    file_type=None,
    settings=None,
    is_custom=False,
    index_last_update=None,
):
    ingestor = None
    try:
        if not read_path:
            raise ValueError(f"No path to ingest: {save_path} is_custom={is_custom}")
        t = time.time()
        logger.debug(f"Find ingestor for {read_path}")
        ingestor = get_ingestor_for_path(
            read_path=read_path,
            file_type=file_type,
            save_path=save_path,
            settings=settings,
            is_custom=is_custom,
            index_last_update=index_last_update,
        )
        logger.debug(f"Start ingestor {ingestor.class_name}")
        skipped = ingestor.start()
        if skipped:
            logger.info(f" {read_path} ingestion skipped!")
        else:
            logger.info(f" {read_path} ingested. time={time.time()-t:.2f}s")
    except Exception as e:
        logger.exception(e)
        logger.error(f" {read_path} ingestion failed. time={time.time()-t:.2f}s")
        if ingestor:
            update_metadata_index(
                ingestor,
                error="Ingestion failed, please check logs for more details.",
            )
        sentry_sdk.capture_exception(e)


def call_ingestion():
    logger.info("Start ingestors.")
    ingest_base_on_settings()
    ingest_base_on_es(pendings=False)
    if BaseSettings.test_mode and BaseSettings.keep_spark_ui_alive:
        time.sleep(1 * 60 * 60)  # keep spark ui alive for 1h
    logger.info("ingestion Finished.")


def call_new_ingestion():
    logger.info("Looking for new ingestions.")
    ingest_base_on_es(pendings=True)
    logger.debug("New ingestions done.")


def run():
    logger.info("Run ingestors.")
    config_elastic_search()
    sched = BlockingScheduler(executors={"default": ThreadPoolExecutor(1)})
    if BaseSettings.incremental_ingestion:
        logger.info("Add ingestors cron job to scheduler.")
        sched.add_job(
            call_ingestion,
            CronTrigger.from_crontab(BaseSettings.ingestor_cron_tab.replace("_", " ")),
            next_run_time=datetime.now(),
            coalesce=True,
            max_instances=1,
        )
        sched.add_job(
            call_new_ingestion,
            trigger="interval",
            minutes=1,
            coalesce=True,
            max_instances=1,
        )
    elif BaseSettings.ingest_on_startup:
        call_ingestion()
    if BaseSettings.on_emr:
        logger.info("Not running ingestor scheculer on emr.")
        return
    logger.info("Run ingestors scheduler.")
    try:
        sched.start()
    except (KeyboardInterrupt, SystemExit):
        pass
    except AttributeError as e:
        if "'NoneType' object has no attribute 'sc'" not in str(e):
            raise e
    logger.info("Stop ingestors scheduler.")
