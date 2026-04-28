import time
import traceback
from datetime import datetime
from celery import Task
from kombu import exceptions as kombu_exceptions

from app.core.celery_app import celery_app
from app.core.metrics import metrics_collector
from app.core.websocket_manager import websocket_manager
from app.services.alert_service import alert_service
from app.core.database import sync_session_maker
from app.models import Task as DBTask, TaskStatus


class BaseTask(Task):
    """
    Base Celery Task with enhanced features:
    - Exponential backoff retry
    - Prometheus metrics collection
    - WebSocket status notifications
    - Dead letter queue handling
    - Alert notifications
    """
    
    abstract = True
    
    max_retries = celery_app.conf.task_max_retries
    retry_backoff = celery_app.conf.task_retry_backoff
    retry_backoff_max = celery_app.conf.task_retry_backoff_max
    retry_jitter = celery_app.conf.task_retry_jitter
    
    def on_success(self, retval, task_id, args, kwargs):
        task_name = self.name
        metrics_collector.task_completed(task_name, task_id, status="SUCCESS")
        
        task_uuid = self._get_task_uuid_from_args(args)
        if task_uuid:
            self._update_task_status(task_uuid, TaskStatus.SUCCESS, result=str(retval))
            self._notify_task_completed(task_uuid, retval)
    
    def on_failure(self, exc, task_id, args, kwargs, einfo):
        task_name = self.name
        error_type = type(exc).__name__
        metrics_collector.task_failed(task_name, task_id, error_type)
        
        task_uuid = self._get_task_uuid_from_args(args)
        if task_uuid:
            self._update_task_status(
                task_uuid, 
                TaskStatus.FAILED, 
                error_message=str(exc),
                traceback=einfo.traceback
            )
            self._notify_task_failed(task_uuid, str(exc))
            
            self._check_and_alert(task_uuid, str(exc))
    
    def on_retry(self, exc, task_id, args, kwargs, einfo):
        task_name = self.name
        retry_count = self.request.retries if hasattr(self.request, 'retries') else 0
        metrics_collector.task_retried(task_name, retry_count)
        
        task_uuid = self._get_task_uuid_from_args(args)
        if task_uuid:
            self._update_retry_count(task_uuid, retry_count)
            self._notify_task_retried(task_uuid, retry_count)
    
    def before_start(self, task_id, args, kwargs):
        task_name = self.name
        metrics_collector.task_started(task_name, task_id)
        
        task_uuid = self._get_task_uuid_from_args(args)
        if task_uuid:
            self._update_task_status(task_uuid, TaskStatus.PROCESSING, started_at=datetime.utcnow())
            self._notify_task_started(task_uuid)
    
    def _get_task_uuid_from_args(self, args) -> str | None:
        if args and len(args) > 0:
            first_arg = args[0]
            if isinstance(first_arg, str) and len(first_arg) == 36:
                try:
                    import uuid
                    uuid.UUID(first_arg)
                    return first_arg
                except ValueError:
                    pass
        return None
    
    def _update_task_status(self, task_uuid: str, status: TaskStatus, **kwargs):
        try:
            with sync_session_maker() as session:
                task = session.query(DBTask).filter(DBTask.uuid == task_uuid).first()
                if task:
                    task.status = status
                    for key, value in kwargs.items():
                        setattr(task, key, value)
                    session.commit()
        except Exception as e:
            print(f"Failed to update task status: {e}")
    
    def _update_retry_count(self, task_uuid: str, retry_count: int):
        try:
            with sync_session_maker() as session:
                task = session.query(DBTask).filter(DBTask.uuid == task_uuid).first()
                if task:
                    task.retry_count = retry_count
                    session.commit()
        except Exception as e:
            print(f"Failed to update retry count: {e}")
    
    def _notify_task_started(self, task_uuid: str):
        try:
            import asyncio
            with sync_session_maker() as session:
                task = session.query(DBTask).filter(DBTask.uuid == task_uuid).first()
                if task:
                    loop = asyncio.new_event_loop()
                    asyncio.set_event_loop(loop)
                    try:
                        loop.run_until_complete(websocket_manager.notify_task_started(task))
                    finally:
                        loop.close()
        except Exception as e:
            print(f"Failed to notify task started: {e}")
    
    def _notify_task_completed(self, task_uuid: str, result):
        try:
            import asyncio
            with sync_session_maker() as session:
                task = session.query(DBTask).filter(DBTask.uuid == task_uuid).first()
                if task:
                    loop = asyncio.new_event_loop()
                    asyncio.set_event_loop(loop)
                    try:
                        loop.run_until_complete(websocket_manager.notify_task_completed(task, {"result": result}))
                    finally:
                        loop.close()
        except Exception as e:
            print(f"Failed to notify task completed: {e}")
    
    def _notify_task_failed(self, task_uuid: str, error: str):
        try:
            import asyncio
            with sync_session_maker() as session:
                task = session.query(DBTask).filter(DBTask.uuid == task_uuid).first()
                if task:
                    loop = asyncio.new_event_loop()
                    asyncio.set_event_loop(loop)
                    try:
                        loop.run_until_complete(websocket_manager.notify_task_failed(task, error))
                    finally:
                        loop.close()
        except Exception as e:
            print(f"Failed to notify task failed: {e}")
    
    def _notify_task_retried(self, task_uuid: str, retry_count: int):
        try:
            import asyncio
            with sync_session_maker() as session:
                task = session.query(DBTask).filter(DBTask.uuid == task_uuid).first()
                if task:
                    task.retry_count = retry_count
                    loop = asyncio.new_event_loop()
                    asyncio.set_event_loop(loop)
                    try:
                        loop.run_until_complete(websocket_manager.notify_task_retried(task))
                    finally:
                        loop.close()
        except Exception as e:
            print(f"Failed to notify task retried: {e}")
    
    def _check_and_alert(self, task_uuid: str, error: str):
        try:
            import asyncio
            with sync_session_maker() as session:
                task = session.query(DBTask).filter(DBTask.uuid == task_uuid).first()
                if task:
                    if task.retry_count >= task.max_retries:
                        loop = asyncio.new_event_loop()
                        asyncio.set_event_loop(loop)
                        try:
                            loop.run_until_complete(alert_service.alert_task_failed(task, error))
                        finally:
                            loop.close()
        except Exception as e:
            print(f"Failed to send alert: {e}")
