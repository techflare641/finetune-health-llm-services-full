import sys
import time
from datetime import timedelta

import sentry_sdk
from helpers.logs import logger
from helpers.settings import settings
from helpers.utils import clean_spark_temp_directory

sentry_sdk.init(
    dsn=settings.sentry_dsn,
    environment=settings.sentry_environment,
)

if __name__ == "__main__":
    mode = sys.argv[1].strip("/") if len(sys.argv) > 1 else settings.run_mode
    if mode == "ingestor":
        from ingestor.main import run
    elif mode == "search":
        from search.main import run
    elif mode == "docqa":
        from docqa.main import run
    elif mode == "meta_analysis:worker":
        from meta_analysis.worker import start_worker as run
    else:
        raise ValueError('run mode not found. Please set "run_mode" env variable.')

    start_time = time.time()
    clean_spark_temp_directory()
    run()
    elapsed_time = str(timedelta(seconds=time.time() - start_time))
    logger.info(f"Elapsed Time: {elapsed_time}")
