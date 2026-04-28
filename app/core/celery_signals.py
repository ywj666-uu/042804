import uuid
import threading
import queue
import asyncio
from datetime import datetime
from typing import Dict, Any, Optional
from concurrent.futures import ThreadPoolExecutor, Future

from celery import signals
from celery.signals import (
    task_prerun,
    task_postrun,
    task_success,
    task_failure,
    task_received,
    task_revoked,
    task_retry,
    after_task_publish
)

from app.core.metrics import metrics_collector
from app.core.database import sync_session_maker
from app.models import Task as DBTask, TaskStatus
from app.core.config import settings
from app.services.alert_service import alert_service


class AsyncEventProcessor:
    """
    异步事件处理器
    使用独立线程和队列处理异步事件，避免阻塞 Celery Worker 主线程
    """
    
    def __init__(self, max_workers: int = 4):
        self._executor = ThreadPoolExecutor(max_workers=max_workers)
        self._pending_tasks: Dict[str, Any] = {}
        self._lock = threading.Lock()
    
    def submit(self, func, *args, **kwargs) -> Future:
        """
        提交异步任务到线程池执行
        """
        return self._executor.submit(func, *args, **kwargs)
    
    def store_task_context(self, task_id: str, context: Dict[str, Any]):
        """
        存储任务上下文（在任务开始前）
        """
        with self._lock:
            self._pending_tasks[task_id] = context
    
    def get_task_context(self, task_id: str) -> Optional[Dict[str, Any]]:
        """
        获取任务上下文（在任务结束时）
        """
        with self._lock:
            return self._pending_tasks.get(task_id)
    
    def remove_task_context(self, task_id: str):
        """
        移除任务上下文
        """
        with self._lock:
            self._pending_tasks.pop(task_id, None)
    
    def shutdown(self):
        self._executor.shutdown(wait=True)


async_event_processor = AsyncEventProcessor()


def _update_db_task_status(task_uuid: str, status: TaskStatus, **kwargs):
    """
    同步更新数据库任务状态
    在独立线程中执行，不阻塞 Worker 主线程
    """
    try:
        with sync_session_maker() as session:
            task = session.query(DBTask).filter(DBTask.uuid == task_uuid).first()
            if task:
                task.status = status
                for key, value in kwargs.items():
                    setattr(task, key, value)
                session.commit()
    except Exception as e:
        print(f"[Signal Handler] Failed to update DB task status: {e}")


def _extract_task_uuid(args: tuple) -> Optional[str]:
    """
    从任务参数中提取 task_uuid
    约定：任务的第一个参数是 task_uuid（36位 UUID 格式）
    """
    if args and len(args) > 0:
        first_arg = args[0]
        if isinstance(first_arg, str) and len(first_arg) == 36:
            try:
                import uuid as uuid_module
                uuid_module.UUID(first_arg)
                return first_arg
            except ValueError:
                pass
    return None


@after_task_publish.connect
def on_task_published(sender=None, headers=None, body=None, **kwargs):
    """
    任务发布到队列时触发
    """
    if headers is None:
        return
    
    task_name = headers.get('task')
    task_id = headers.get('id')
    argsrepr = headers.get('argsrepr', '[]')
    
    try:
        import ast
        args = ast.literal_eval(argsrepr)
    except:
        args = []
    
    task_uuid = _extract_task_uuid(args)
    
    metrics_collector.task_submitted(task_name or 'unknown')
    
    if task_uuid:
        async_event_processor.submit(
            _update_db_task_status,
            task_uuid,
            TaskStatus.PENDING
        )


@task_prerun.connect
def on_task_prerun(task_id=None, task=None, args=None, kwargs=None, **kwargs_extra):
    """
    任务开始执行前触发
    """
    task_name = task.name if task else 'unknown'
    
    metrics_collector.task_started(task_name, task_id)
    
    task_uuid = _extract_task_uuid(args or ())
    
    if task_uuid:
        context = {
            'task_uuid': task_uuid,
            'task_name': task_name,
            'start_time': datetime.utcnow()
        }
        async_event_processor.store_task_context(task_id, context)
        
        async_event_processor.submit(
            _update_db_task_status,
            task_uuid,
            TaskStatus.PROCESSING,
            started_at=datetime.utcnow()
        )


@task_success.connect
def on_task_success(sender=None, result=None, **kwargs):
    """
    任务执行成功时触发
    """
    task_id = kwargs.get('task_id')
    task_name = sender.name if sender else 'unknown'
    
    metrics_collector.task_completed(task_name, task_id, status="SUCCESS")
    
    context = async_event_processor.get_task_context(task_id)
    if context:
        task_uuid = context.get('task_uuid')
        if task_uuid:
            async_event_processor.submit(
                _update_db_task_status,
                task_uuid,
                TaskStatus.SUCCESS,
                completed_at=datetime.utcnow(),
                result=str(result)
            )
        
        async_event_processor.remove_task_context(task_id)


@task_failure.connect
def on_task_failure(sender=None, exception=None, args=None, kwargs=None, 
                     traceback=None, einfo=None, task_id=None, **kwargs_extra):
    """
    任务执行失败时触发
    """
    task_name = sender.name if sender else 'unknown'
    error_type = type(exception).__name__ if exception else 'Unknown'
    
    metrics_collector.task_failed(task_name, task_id, error_type)
    
    context = async_event_processor.get_task_context(task_id)
    if context:
        task_uuid = context.get('task_uuid')
        if task_uuid:
            error_msg = str(exception) if exception else 'Unknown error'
            
            async_event_processor.submit(
                _update_db_task_status,
                task_uuid,
                TaskStatus.FAILED,
                completed_at=datetime.utcnow(),
                error_message=error_msg,
                traceback=str(einfo) if einfo else None
            )
            
            async_event_processor.submit(
                _check_and_send_alert,
                task_uuid,
                error_msg,
                task_name
            )
        
        async_event_processor.remove_task_context(task_id)


@task_retry.connect
def on_task_retry(sender=None, request=None, reason=None, **kwargs):
    """
    任务重试时触发
    """
    task_name = sender.name if sender else 'unknown'
    retry_count = request.retries if hasattr(request, 'retries') else 0
    task_id = request.id if hasattr(request, 'id') else None
    
    metrics_collector.task_retried(task_name, retry_count)
    
    if task_id:
        context = async_event_processor.get_task_context(task_id)
        if context:
            task_uuid = context.get('task_uuid')
            if task_uuid:
                async_event_processor.submit(
                    _update_db_task_status,
                    task_uuid,
                    TaskStatus.PENDING,
                    retry_count=retry_count
                )


@task_revoked.connect
def on_task_revoked(sender=None, request=None, terminated=None, signum=None, **kwargs):
    """
    任务被取消时触发
    """
    task_id = request.id if hasattr(request, 'id') else None
    
    if task_id:
        context = async_event_processor.get_task_context(task_id)
        if context:
            task_uuid = context.get('task_uuid')
            if task_uuid:
                async_event_processor.submit(
                    _update_db_task_status,
                    task_uuid,
                    TaskStatus.CANCELLED,
                    cancelled_at=datetime.utcnow()
                )
        
        async_event_processor.remove_task_context(task_id)


def _check_and_send_alert(task_uuid: str, error: str, task_name: str):
    """
    检查是否需要发送告警
    在独立线程中执行
    """
    if not settings.ALERT_ON_FAILED_TASK:
        return
    
    try:
        with sync_session_maker() as session:
            task = session.query(DBTask).filter(DBTask.uuid == task_uuid).first()
            if task:
                if task.retry_count >= task.max_retries:
                    import asyncio
                    loop = asyncio.new_event_loop()
                    asyncio.set_event_loop(loop)
                    try:
                        loop.run_until_complete(
                            alert_service.alert_task_failed(task, error)
                        )
                    finally:
                        loop.close()
    except Exception as e:
        print(f"[Signal Handler] Failed to send alert: {e}")


def register_signal_handlers():
    """
    注册所有信号处理器
    应该在应用启动时调用
    """
    pass
