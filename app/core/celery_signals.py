"""
Celery 信号处理器（简化版）
- 不再直接处理业务逻辑
- 只负责发送轻量级的监控任务到 monitoring 队列
- 完全利用 Celery 原生的可靠性
- 避免多线程和异步事件循环的复杂性

工作流程：
Celery 信号 → 发送监控任务 → 监控 Worker 消费 → 处理数据库/告警/通知
"""

import ast
from typing import Dict, Any, Optional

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

from app.tasks.monitoring_tasks import (
    process_task_submit,
    process_task_start,
    process_task_complete,
    process_task_retry,
    process_task_cancel,
    update_task_status,
    record_metrics
)
from app.models import TaskStatus


_task_context_store: Dict[str, Dict[str, Any]] = {}
"""
简单的任务上下文存储
用于在 task_prerun 时存储上下文，在 task_success/task_failure 时使用
Key: Celery task_id
Value: {'task_uuid': ..., 'task_name': ...}
"""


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


def _extract_task_uuid_from_argsrepr(argsrepr: str) -> Optional[str]:
    """
    从 argsrepr 字符串中提取 task_uuid
    用于 after_task_publish 信号（此时只有字符串表示的参数）
    """
    try:
        args = ast.literal_eval(argsrepr)
        return _extract_task_uuid(tuple(args) if isinstance(args, list) else args)
    except (ValueError, SyntaxError):
        return None


@after_task_publish.connect
def on_task_published(sender=None, headers=None, body=None, **kwargs):
    """
    任务发布到队列后触发
    发送 process_task_submit 监控任务
    
    注意：
    - 此时任务还没有开始执行
    - 我们可以获取到: task_name, task_id, argsrepr
    - 我们可以从 argsrepr 中提取 task_uuid
    """
    if headers is None:
        return
    
    task_name = headers.get('task')
    task_id = headers.get('id')
    argsrepr = headers.get('argsrepr', '[]')
    
    task_uuid = _extract_task_uuid_from_argsrepr(argsrepr)
    
    if task_uuid:
        process_task_submit.delay(
            task_uuid=str(task_uuid),
            task_name=str(task_name) if task_name else 'unknown',
            celery_task_id=str(task_id) if task_id else ''
        )
        print(f"[Signal] Task published: {task_name} ({task_uuid})")


@task_prerun.connect
def on_task_prerun(task_id=None, task=None, args=None, kwargs=None, **kwargs_extra):
    """
    任务开始执行前触发
    1. 存储任务上下文（task_uuid, task_name）
    2. 发送 process_task_start 监控任务
    """
    task_name = task.name if task else 'unknown'
    
    task_uuid = _extract_task_uuid(args or ())
    
    if task_uuid and task_id:
        _task_context_store[task_id] = {
            'task_uuid': task_uuid,
            'task_name': task_name
        }
        
        process_task_start.delay(
            task_uuid=str(task_uuid),
            task_name=str(task_name),
            task_id=str(task_id)
        )
        print(f"[Signal] Task started: {task_name} ({task_uuid})")


@task_success.connect
def on_task_success(sender=None, result=None, **kwargs):
    """
    任务执行成功时触发
    发送 process_task_complete 监控任务（状态=SUCCESS）
    """
    task_id = kwargs.get('task_id')
    task_name = sender.name if sender else 'unknown'
    
    if not task_id:
        return
    
    context = _task_context_store.pop(task_id, None)
    
    if context:
        task_uuid = context.get('task_uuid')
        
        if task_uuid:
            process_task_complete.delay(
                task_uuid=str(task_uuid),
                task_name=str(task_name),
                task_id=str(task_id),
                status='SUCCESS',
                result=result
            )
            print(f"[Signal] Task succeeded: {task_name} ({task_uuid})")


@task_failure.connect
def on_task_failure(sender=None, exception=None, args=None, kwargs=None, 
                     traceback=None, einfo=None, task_id=None, **kwargs_extra):
    """
    任务执行失败时触发
    发送 process_task_complete 监控任务（状态=FAILED）
    """
    task_name = sender.name if sender else 'unknown'
    error_message = str(exception) if exception else 'Unknown error'
    traceback_info = str(einfo) if einfo else None
    
    context = None
    if task_id:
        context = _task_context_store.pop(task_id, None)
    
    if not context:
        task_uuid = _extract_task_uuid(args or ())
        if task_uuid:
            context = {'task_uuid': task_uuid, 'task_name': task_name}
    
    if context:
        task_uuid = context.get('task_uuid')
        stored_task_name = context.get('task_name', task_name)
        
        if task_uuid:
            retry_count = context.get('retry_count', 0) if context else 0
            
            process_task_complete.delay(
                task_uuid=str(task_uuid),
                task_name=str(stored_task_name),
                task_id=str(task_id) if task_id else '',
                status='FAILED',
                error_message=error_message,
                traceback_info=traceback_info,
                retry_count=retry_count,
                max_retries=5
            )
            print(f"[Signal] Task failed: {stored_task_name} ({task_uuid})")


@task_retry.connect
def on_task_retry(sender=None, request=None, reason=None, **kwargs):
    """
    任务重试时触发
    发送 process_task_retry 监控任务
    """
    task_name = sender.name if sender else 'unknown'
    retry_count = request.retries if hasattr(request, 'retries') else 0
    task_id = request.id if hasattr(request, 'id') else None
    args = request.args if hasattr(request, 'args') else ()
    
    task_uuid = _extract_task_uuid(args)
    
    if task_uuid:
        if task_id:
            context = _task_context_store.get(task_id, {})
            context['retry_count'] = retry_count
            _task_context_store[task_id] = context
        
        process_task_retry.delay(
            task_uuid=str(task_uuid),
            task_name=str(task_name),
            retry_count=int(retry_count),
            reason=str(reason) if reason else None
        )
        print(f"[Signal] Task retry: {task_name} ({task_uuid}), count: {retry_count}")


@task_revoked.connect
def on_task_revoked(sender=None, request=None, terminated=None, signum=None, **kwargs):
    """
    任务被取消时触发
    发送 process_task_cancel 监控任务
    """
    task_id = request.id if hasattr(request, 'id') else None
    args = request.args if hasattr(request, 'args') else ()
    
    if task_id:
        _task_context_store.pop(task_id, None)
    
    task_uuid = _extract_task_uuid(args)
    
    if task_uuid:
        process_task_cancel.delay(
            task_uuid=str(task_uuid)
        )
        print(f"[Signal] Task revoked: {task_uuid}")


def register_signal_handlers():
    """
    注册所有信号处理器
    应该在应用启动时调用
    """
    pass
