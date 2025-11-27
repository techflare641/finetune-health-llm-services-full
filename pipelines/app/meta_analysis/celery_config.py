from celery import Celery
from helpers.settings import settings
from kombu import Exchange, Queue

# Create a Celery instance and configure it to use Redis
app = Celery(
    "MetaAnalysis",
    broker=settings.REDIS_URL,
    backend=settings.REDIS_URL,
    broker_connection_retry_on_startup=True,
)

DEAFAULT_QUEUE_NAME = "meta_analysis"

app.conf.task_queues = (
    Queue(
        DEAFAULT_QUEUE_NAME,
        Exchange(DEAFAULT_QUEUE_NAME),
        routing_key=DEAFAULT_QUEUE_NAME,
    ),
)

app.conf.update(
    result_expires=60,
    task_queue_max_priority=10,
    worker_concurrency=settings.workers_count,
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=settings.worker_prefetch_multiplier,
    task_default_queue=DEAFAULT_QUEUE_NAME,
    task_default_exchange=DEAFAULT_QUEUE_NAME,
    task_default_routing_key=DEAFAULT_QUEUE_NAME,
)
app.conf.broker_transport_options = {
    "queue_order_strategy": "priority",
    "priority_steps": list(range(10)),
    'visibility_timeout': 12 * 3600, #12h
}
