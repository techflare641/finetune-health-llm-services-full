from celery import Celery
from helpers.settings import settings
from kombu import Exchange, Queue

# Create a Celery instance and configure it to use Redis
app = Celery(
    "Embedding Service",
    broker=settings.REDIS_URL,
    backend=settings.REDIS_URL,
    broker_connection_retry_on_startup=True,
)

DEAFAULT_QUEUE_NAME = "embedding_service"

app.conf.task_queues = (
    Queue(
        DEAFAULT_QUEUE_NAME,
        Exchange(DEAFAULT_QUEUE_NAME),
        routing_key=DEAFAULT_QUEUE_NAME,
    ),
)

app.conf.update(
    task_default_queue=DEAFAULT_QUEUE_NAME,
    task_default_exchange=DEAFAULT_QUEUE_NAME,
    task_default_routing_key=DEAFAULT_QUEUE_NAME,
)
