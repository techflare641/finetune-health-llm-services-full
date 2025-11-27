from celery_config import app
from settings import settings
from tasks import *


def start_worker():
    worker = app.Worker(app=app, loglevel=settings.log_level)
    worker.start()
