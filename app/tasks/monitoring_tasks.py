"""
监控任务模块
- 专门处理任务状态更新、数据库写入、WebSocket 推送、告警通知等横切关注点
- 利用 Celery 原生的可靠性，完全避免多线程和异步事件循环的复杂性
- 由独立的监控 Worker 消费，不阻塞业务 Worker
- 完全同步，使用连接池，高性能，线程安全

工作流程：
1. 业务 Worker 触发 Celery 信号
2. 信号处理器发送监控任务到 monitoring 队列
3. 监控 Worker 消费监控任务：
   a. 更新数据库状态
   b. 记录 Prometheus 指标
   c. 发布消息到 Redis Pub/Sub（用于 WebSocket 实时推送）
   d. 发送告警（如果需要）
"""

import time
import traceback
from datetime import datetime
from typing import Dict, Any, Optional

from celery import Task as CeleryTask
from app.core.celery_app import celery_app
from app.core.database import sync_session_maker
from app.models import Task as DBTask, TaskStatus
from app.core.metrics import metrics_collector
from app.core.config import settings
from app.core.redis_publisher import redis_publisher
from app.services.alert_service import alert_service


class MonitoringBaseTask(CeleryTask):
    """
    监控任务基类
    - 低优先级，不影响业务任务
    - 专门的 monitoring 队列
    - 自带重试策略
    """
    abstract = True
    queue = 'monitoring'
    max_retries = 3
    retry_backoff = True
    retry_backoff_max = 60


@celery_app.task(
    bind=True,
    base=MonitoringBaseTask,
    name="app.tasks.monitoring_tasks.update_task_status"
)
def update_task_status(
    self,
    task_uuid: str,
    status: str,
    extra: Dict[str, Any] = None
):
    """
    更新任务状态到数据库
    
    Args:
        task_uuid: 任务 UUID
        status: 目标状态 (PENDING, PROCESSING, SUCCESS, FAILED, CANCELLED)
        extra: 额外字段（如 result, error_message, started_at, completed_at 等）
    """
    extra = extra or {}
    
    try:
        status_enum = TaskStatus(status)
    except ValueError:
        print(f"[Monitoring] Invalid status: {status}")
        return
    
    try:
        with sync_session_maker() as session:
            task = session.query(DBTask).filter(DBTask.uuid == task_uuid).first()
            
            if not task:
                print(f"[Monitoring] Task not found: {task_uuid}")
                return
            
            task.status = status_enum
            
            if 'started_at' in extra:
                task.started_at = extra['started_at']
            if 'completed_at' in extra:
                task.completed_at = extra['completed_at']
            if 'cancelled_at' in extra:
                task.cancelled_at = extra['cancelled_at']
            if 'result' in extra:
                task.set_result(extra['result'])
            if 'error_message' in extra:
                task.error_message = str(extra['error_message'])
            if 'traceback' in extra:
                task.traceback = str(extra['traceback'])
            if 'retry_count' in extra:
                task.retry_count = int(extra['retry_count'])
            if 'celery_task_id' in extra:
                task.celery_task_id = str(extra['celery_task_id'])
            
            session.commit()
            print(f"[Monitoring] Task {task_uuid} status updated to {status}")
            
    except Exception as e:
        print(f"[Monitoring] Failed to update task status: {e}")
        traceback.print_exc()
        raise


@celery_app.task(
    bind=True,
    base=MonitoringBaseTask,
    name="app.tasks.monitoring_tasks.record_metrics"
)
def record_metrics(
    self,
    metric_type: str,
    task_name: str = None,
    task_id: str = None,
    extra: Dict[str, Any] = None
):
    """
    记录 Prometheus 指标
    
    Args:
        metric_type: 指标类型 (submitted, started, completed, failed, retried)
        task_name: 任务名称
        task_id: Celery 任务 ID
        extra: 额外信息
    """
    extra = extra or {}
    
    try:
        if metric_type == 'submitted':
            metrics_collector.task_submitted(task_name or 'unknown')
        elif metric_type == 'started':
            metrics_collector.task_started(task_name or 'unknown', task_id)
        elif metric_type == 'completed':
            status = extra.get('status', 'SUCCESS')
            metrics_collector.task_completed(task_name or 'unknown', task_id, status)
        elif metric_type == 'failed':
            error_type = extra.get('error_type', 'Unknown')
            metrics_collector.task_failed(task_name or 'unknown', task_id, error_type)
        elif metric_type == 'retried':
            retry_count = extra.get('retry_count', 0)
            metrics_collector.task_retried(task_name or 'unknown', retry_count)
        
        print(f"[Monitoring] Metric recorded: {metric_type} for {task_name}")
        
    except Exception as e:
        print(f"[Monitoring] Failed to record metrics: {e}")


@celery_app.task(
    bind=True,
    base=MonitoringBaseTask,
    name="app.tasks.monitoring_tasks.send_failure_alert"
)
def send_failure_alert(
    self,
    task_uuid: str,
    error_message: str,
    task_name: str = None
):
    """
    发送任务失败告警
    当任务达到最大重试次数时触发
    
    Args:
        task_uuid: 任务 UUID
        error_message: 错误信息
        task_name: 任务名称
    """
    if not settings.ALERT_ON_FAILED_TASK:
        return
    
    try:
        with sync_session_maker() as session:
            task = session.query(DBTask).filter(DBTask.uuid == task_uuid).first()
            
            if not task:
                print(f"[Monitoring] Task not found for alert: {task_uuid}")
                return
            
            if task.retry_count < task.max_retries:
                print(f"[Monitoring] Task {task_uuid} retry count {task.retry_count} < max {task.max_retries}, skipping alert")
                return
            
            import asyncio
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            try:
                loop.run_until_complete(
                    alert_service.alert_task_failed(task, error_message)
                )
            finally:
                loop.close()
            
            print(f"[Monitoring] Failure alert sent for task {task_uuid}")
            
    except Exception as e:
        print(f"[Monitoring] Failed to send failure alert: {e}")


@celery_app.task(
    bind=True,
    base=MonitoringBaseTask,
    name="app.tasks.monitoring_tasks.publish_websocket_event"
)
def publish_websocket_event(
    self,
    task_uuid: str,
    event_type: str,
    task_name: str = None,
    status: str = None,
    user_id: int = None,
    extra: Dict[str, Any] = None
):
    """
    发布 WebSocket 事件到 Redis Pub/Sub
    FastAPI 应用会订阅这些事件并推送到 WebSocket 客户端
    
    完全同步，使用连接池，高性能，线程安全
    
    Args:
        task_uuid: 任务 UUID
        event_type: 事件类型 (submitted, started, completed, failed, cancelled, retried)
        task_name: 任务名称
        status: 任务状态
        user_id: 用户 ID
        extra: 额外信息
    """
    try:
        redis_publisher.publish_task_event(
            task_uuid=task_uuid,
            event_type=event_type,
            task_name=task_name,
            status=status,
            user_id=user_id,
            extra=extra
        )
        print(f"[Monitoring] WebSocket event published: {event_type} for task {task_uuid}")
        
    except Exception as e:
        print(f"[Monitoring] Failed to publish WebSocket event: {e}")
        raise


@celery_app.task(
    bind=True,
    base=MonitoringBaseTask,
    name="app.tasks.monitoring_tasks.process_task_complete"
)
def process_task_complete(
    self,
    task_uuid: str,
    task_name: str,
    task_id: str,
    status: str,
    result: Any = None,
    error_message: str = None,
    traceback_info: str = None,
    retry_count: int = None,
    max_retries: int = None,
    user_id: int = None
):
    """
    统一处理任务完成事件（成功或失败）
    
    这个任务是一个聚合任务，一次性处理：
    1. 更新数据库状态
    2. 记录指标
    3. 发送告警（如果需要）
    4. 发布 WebSocket 事件
    
    Args:
        task_uuid: 任务 UUID
        task_name: 任务名称
        task_id: Celery 任务 ID
        status: 任务状态 (SUCCESS, FAILED)
        result: 任务结果（成功时）
        error_message: 错误信息（失败时）
        traceback_info: 堆栈信息（失败时）
        retry_count: 当前重试次数
        max_retries: 最大重试次数
        user_id: 用户 ID
    """
    extra = {
        'completed_at': datetime.utcnow()
    }
    
    if result is not None:
        extra['result'] = result
    if error_message is not None:
        extra['error_message'] = error_message
    if traceback_info is not None:
        extra['traceback'] = traceback_info
    if retry_count is not None:
        extra['retry_count'] = retry_count
    
    update_task_status.delay(task_uuid, status, extra)
    
    record_metrics.delay('completed', task_name, task_id, {'status': status})
    
    event_type = 'completed' if status == 'SUCCESS' else 'failed'
    websocket_extra = {}
    if result is not None:
        websocket_extra['result'] = result
    if error_message is not None:
        websocket_extra['error'] = error_message
    if retry_count is not None:
        websocket_extra['retry_count'] = retry_count
    
    publish_websocket_event.delay(
        task_uuid=task_uuid,
        event_type=event_type,
        task_name=task_name,
        status=status,
        user_id=user_id,
        extra=websocket_extra
    )
    
    if status == 'FAILED' and settings.ALERT_ON_FAILED_TASK:
        if retry_count is not None and max_retries is not None:
            if retry_count >= max_retries:
                send_failure_alert.delay(
                    task_uuid,
                    error_message or 'Unknown error',
                    task_name
                )
    
    print(f"[Monitoring] Processed task complete: {task_uuid} - {status}")


@celery_app.task(
    bind=True,
    base=MonitoringBaseTask,
    name="app.tasks.monitoring_tasks.process_task_start"
)
def process_task_start(
    self,
    task_uuid: str,
    task_name: str,
    task_id: str,
    user_id: int = None
):
    """
    统一处理任务开始事件
    
    Args:
        task_uuid: 任务 UUID
        task_name: 任务名称
        task_id: Celery 任务 ID
        user_id: 用户 ID
    """
    update_task_status.delay(
        task_uuid,
        'PROCESSING',
        {'started_at': datetime.utcnow()}
    )
    
    record_metrics.delay('started', task_name, task_id)
    
    publish_websocket_event.delay(
        task_uuid=task_uuid,
        event_type='started',
        task_name=task_name,
        status='PROCESSING',
        user_id=user_id
    )
    
    print(f"[Monitoring] Processed task start: {task_uuid}")


@celery_app.task(
    bind=True,
    base=MonitoringBaseTask,
    name="app.tasks.monitoring_tasks.process_task_submit"
)
def process_task_submit(
    self,
    task_uuid: str,
    task_name: str,
    celery_task_id: str,
    user_id: int = None
):
    """
    统一处理任务提交事件（发布到队列后）
    
    Args:
        task_uuid: 任务 UUID
        task_name: 任务名称
        celery_task_id: Celery 任务 ID
        user_id: 用户 ID
    """
    update_task_status.delay(
        task_uuid,
        'PENDING',
        {'celery_task_id': celery_task_id}
    )
    
    record_metrics.delay('submitted', task_name)
    
    publish_websocket_event.delay(
        task_uuid=task_uuid,
        event_type='submitted',
        task_name=task_name,
        status='PENDING',
        user_id=user_id,
        extra={'celery_task_id': celery_task_id}
    )
    
    print(f"[Monitoring] Processed task submit: {task_uuid}")


@celery_app.task(
    bind=True,
    base=MonitoringBaseTask,
    name="app.tasks.monitoring_tasks.process_task_retry"
)
def process_task_retry(
    self,
    task_uuid: str,
    task_name: str,
    retry_count: int,
    reason: str = None,
    user_id: int = None
):
    """
    统一处理任务重试事件
    
    Args:
        task_uuid: 任务 UUID
        task_name: 任务名称
        retry_count: 当前重试次数
        reason: 重试原因
        user_id: 用户 ID
    """
    update_task_status.delay(
        task_uuid,
        'PENDING',
        {'retry_count': retry_count}
    )
    
    record_metrics.delay('retried', task_name, extra={'retry_count': retry_count})
    
    publish_websocket_event.delay(
        task_uuid=task_uuid,
        event_type='retried',
        task_name=task_name,
        status='PENDING',
        user_id=user_id,
        extra={'retry_count': retry_count, 'reason': reason}
    )
    
    print(f"[Monitoring] Processed task retry: {task_uuid} (count: {retry_count})")


@celery_app.task(
    bind=True,
    base=MonitoringBaseTask,
    name="app.tasks.monitoring_tasks.process_task_cancel"
)
def process_task_cancel(
    self,
    task_uuid: str,
    task_name: str = None,
    user_id: int = None
):
    """
    统一处理任务取消事件
    
    Args:
        task_uuid: 任务 UUID
        task_name: 任务名称
        user_id: 用户 ID
    """
    update_task_status.delay(
        task_uuid,
        'CANCELLED',
        {'cancelled_at': datetime.utcnow()}
    )
    
    publish_websocket_event.delay(
        task_uuid=task_uuid,
        event_type='cancelled',
        task_name=task_name,
        status='CANCELLED',
        user_id=user_id
    )
    
    print(f"[Monitoring] Processed task cancel: {task_uuid}")
