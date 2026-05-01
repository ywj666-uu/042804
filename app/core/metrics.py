import time
from datetime import datetime, timedelta
from typing import Optional
from prometheus_client import (
    Counter,
    Gauge,
    Histogram,
    Summary,
    generate_latest,
    CONTENT_TYPE_LATEST
)
from app.core.config import settings


TASKS_SUBMITTED = Counter(
    'tasks_submitted_total',
    'Total number of tasks submitted',
    ['task_name', 'priority']
)

TASKS_STARTED = Counter(
    'tasks_started_total',
    'Total number of tasks started',
    ['task_name']
)

TASKS_COMPLETED = Counter(
    'tasks_completed_total',
    'Total number of tasks completed',
    ['task_name', 'status']
)

TASKS_FAILED = Counter(
    'tasks_failed_total',
    'Total number of failed tasks',
    ['task_name', 'error_type']
)

TASKS_RETRIED = Counter(
    'tasks_retried_total',
    'Total number of task retries',
    ['task_name', 'retry_count']
)

TASKS_DURATION = Histogram(
    'tasks_duration_seconds',
    'Task execution duration in seconds',
    ['task_name'],
    buckets=(0.1, 0.5, 1.0, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0)
)

TASKS_IN_PROGRESS = Gauge(
    'tasks_in_progress',
    'Number of tasks currently in progress',
    ['task_name']
)

TASKS_QUEUED = Gauge(
    'tasks_queued',
    'Number of tasks currently queued',
    ['queue_name']
)

TASK_SUCCESS_RATE = Gauge(
    'task_success_rate',
    'Task success rate over the last period',
    ['period']
)

API_REQUESTS = Counter(
    'api_requests_total',
    'Total number of API requests',
    ['endpoint', 'method', 'status_code']
)

API_DURATION = Histogram(
    'api_duration_seconds',
    'API request duration in seconds',
    ['endpoint', 'method']
)

ACTIVE_WEBSOCKET_CONNECTIONS = Gauge(
    'active_websocket_connections',
    'Number of active WebSocket connections'
)


class MetricsCollector:
    def __init__(self):
        self._task_start_times: dict[str, float] = {}
        self._request_start_times: dict[str, float] = {}
    
    def task_submitted(self, task_name: str, priority: str = "MEDIUM"):
        TASKS_SUBMITTED.labels(task_name=task_name, priority=priority).inc()
    
    def task_started(self, task_name: str, task_id: str):
        TASKS_STARTED.labels(task_name=task_name).inc()
        TASKS_IN_PROGRESS.labels(task_name=task_name).inc()
        self._task_start_times[task_id] = time.time()
    
    def task_completed(self, task_name: str, task_id: str, status: str = "SUCCESS"):
        TASKS_COMPLETED.labels(task_name=task_name, status=status).inc()
        TASKS_IN_PROGRESS.labels(task_name=task_name).dec()
        
        if task_id in self._task_start_times:
            duration = time.time() - self._task_start_times[task_id]
            TASKS_DURATION.labels(task_name=task_name).observe(duration)
            del self._task_start_times[task_id]
    
    def task_failed(self, task_name: str, task_id: str, error_type: str = "Exception"):
        TASKS_FAILED.labels(task_name=task_name, error_type=error_type).inc()
        self.task_completed(task_name, task_id, status="FAILED")
    
    def task_retried(self, task_name: str, retry_count: int):
        TASKS_RETRIED.labels(task_name=task_name, retry_count=str(retry_count)).inc()
    
    def api_request_started(self, request_id: str, endpoint: str, method: str):
        self._request_start_times[request_id] = time.time()
    
    def api_request_completed(
        self,
        request_id: str,
        endpoint: str,
        method: str,
        status_code: int
    ):
        API_REQUESTS.labels(
            endpoint=endpoint,
            method=method,
            status_code=str(status_code)
        ).inc()
        
        if request_id in self._request_start_times:
            duration = time.time() - self._request_start_times[request_id]
            API_DURATION.labels(endpoint=endpoint, method=method).observe(duration)
            del self._request_start_times[request_id]
    
    def websocket_connection_added(self):
        ACTIVE_WEBSOCKET_CONNECTIONS.inc()
    
    def websocket_connection_removed(self):
        ACTIVE_WEBSOCKET_CONNECTIONS.dec()
    
    def update_queued_tasks(self, queue_name: str, count: int):
        TASKS_QUEUED.labels(queue_name=queue_name).set(count)
    
    def update_success_rate(self, rate: float, period: str = "1h"):
        TASK_SUCCESS_RATE.labels(period=period).set(rate)


metrics_collector = MetricsCollector()


def get_metrics_content() -> tuple[bytes, str]:
    return generate_latest(), CONTENT_TYPE_LATEST
