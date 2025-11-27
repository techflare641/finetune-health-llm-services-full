from celery import Celery
from kombu import Exchange, Queue
from settings import settings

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
    result_expires=1200,
    task_time_limit=660,
    task_soft_time_limit=600,
    task_queue_max_priority=10,
    worker_concurrency=settings.workers_count,
    task_acks_late=True,
    worker_prefetch_multiplier=1,
    task_default_queue=DEAFAULT_QUEUE_NAME,
    task_default_exchange=DEAFAULT_QUEUE_NAME,
    task_default_routing_key=DEAFAULT_QUEUE_NAME,
)
app.conf.broker_transport_options = {
    "queue_order_strategy": "priority",
    "priority_steps": list(range(10)),
}
