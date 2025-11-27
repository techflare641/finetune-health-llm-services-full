from helpers.logs import logger
from meta_analysis.celery_config import app
from meta_analysis.connection_settings import close_connections
from meta_analysis.tasks import *


def start_worker():
    worker = app.Worker(app=app, loglevel="warn")
    worker.start()


if __name__ == "__main__":
    try:
        start_worker()
    finally:
        close_connections()
