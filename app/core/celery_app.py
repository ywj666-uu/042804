from datetime import timedelta
from celery import Celery
from celery.schedules import crontab
from kombu import Exchange, Queue

from app.core.config import settings


default_exchange = Exchange('default', type='direct')
dlx_exchange = Exchange(settings.CELERY_DEAD_LETTER_EXCHANGE, type='direct')


task_queues = (
    Queue(
        'default',
        default_exchange,
        routing_key='default',
        queue_arguments={
            'x-dead-letter-exchange': settings.CELERY_DEAD_LETTER_EXCHANGE,
            'x-dead-letter-routing-key': settings.CELERY_DEAD_LETTER_ROUTING_KEY
        }
    ),
    Queue(
        'high_priority',
        default_exchange,
        routing_key='high_priority',
        queue_arguments={
            'x-max-priority': 10,
            'x-dead-letter-exchange': settings.CELERY_DEAD_LETTER_EXCHANGE,
            'x-dead-letter-routing-key': settings.CELERY_DEAD_LETTER_ROUTING_KEY
        }
    ),
    Queue(
        'low_priority',
        default_exchange,
        routing_key='low_priority',
        queue_arguments={
            'x-dead-letter-exchange': settings.CELERY_DEAD_LETTER_EXCHANGE,
            'x-dead-letter-routing-key': settings.CELERY_DEAD_LETTER_ROUTING_KEY
        }
    ),
    Queue(
        'monitoring',
        default_exchange,
        routing_key='monitoring',
        queue_arguments={
            'x-dead-letter-exchange': settings.CELERY_DEAD_LETTER_EXCHANGE,
            'x-dead-letter-routing-key': settings.CELERY_DEAD_LETTER_ROUTING_KEY
        }
    ),
    Queue(
        settings.CELERY_DEAD_LETTER_QUEUE,
        dlx_exchange,
        routing_key=settings.CELERY_DEAD_LETTER_ROUTING_KEY
    ),
)


task_routes = {
    'app.tasks.sample_tasks.long_running_task': {
        'queue': 'default',
        'routing_key': 'default'
    },
    'app.tasks.sample_tasks.data_processing_task': {
        'queue': 'high_priority',
        'routing_key': 'high_priority'
    },
    'app.tasks.sample_tasks.email_sending_task': {
        'queue': 'low_priority',
        'routing_key': 'low_priority'
    },
    'app.tasks.monitoring_tasks.*': {
        'queue': 'monitoring',
        'routing_key': 'monitoring'
    },
}


celery_app = Celery(
    "tasks",
    broker=settings.CELERY_BROKER_URL,
    backend=settings.CELERY_RESULT_BACKEND
)

celery_app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    timezone="UTC",
    enable_utc=True,
    task_track_started=True,
    task_time_limit=3600,
    task_soft_time_limit=1800,
    worker_prefetch_multiplier=settings.CELERY_WORKER_PREFETCH_MULTIPLIER,
    task_acks_late=settings.CELERY_ACKS_LATE,
    worker_max_tasks_per_child=1000,
    worker_max_memory_per_child=100000,
    task_default_queue='default',
    task_queues=task_queues,
    task_routes=task_routes,
    task_default_exchange='default',
    task_default_routing_key='default',
    task_max_retries=settings.CELERY_TASK_MAX_RETRIES,
    task_retry_backoff=settings.CELERY_TASK_RETRY_BACKOFF,
    task_retry_backoff_max=settings.CELERY_TASK_RETRY_BACKOFF_MAX,
    task_retry_jitter=settings.CELERY_TASK_RETRY_JITTER,
    result_expires=86400,
    task_compression=None,
    result_compression=None,
)


celery_app.autodiscover_tasks(["app.tasks"])
