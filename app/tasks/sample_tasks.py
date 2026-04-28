import time
import random
from datetime import datetime
from typing import List, Dict

from app.core.celery_app import celery_app
from app.tasks.base_task import (
    BaseTask,
    HighPriorityTask,
    LowPriorityTask,
    DefaultPriorityTask
)


@celery_app.task(
    bind=True,
    base=DefaultPriorityTask,
    name="app.tasks.sample_tasks.long_running_task"
)
def long_running_task(self, task_uuid: str, duration: int = 10, should_fail: bool = False):
    """
    模拟长时间运行的任务
    :param task_uuid: 任务UUID（约定：第一个参数）
    :param duration: 任务持续时间（秒）
    :param should_fail: 是否模拟失败
    """
    if should_fail:
        raise ValueError("任务被配置为失败")
    
    total_steps = 10
    for i in range(total_steps):
        time.sleep(duration / total_steps)
        progress = (i + 1) / total_steps * 100
        self.update_state(
            state='PROGRESS',
            meta={
                'current': i + 1,
                'total': total_steps,
                'progress': progress
            }
        )
    
    return {
        "status": "success",
        "duration": duration,
        "completed_at": datetime.utcnow().isoformat(),
        "message": f"任务成功完成，耗时 {duration} 秒"
    }


@celery_app.task(
    bind=True,
    base=HighPriorityTask,
    name="app.tasks.sample_tasks.data_processing_task"
)
def data_processing_task(self, task_uuid: str, data: List[Dict], operation: str = "transform"):
    """
    模拟数据处理任务（高优先级）
    :param task_uuid: 任务UUID
    :param data: 待处理的数据
    :param operation: 操作类型
    """
    processed_data = []
    total = len(data)
    
    for idx, item in enumerate(data):
        time.sleep(0.1)
        
        if operation == "transform":
            processed_item = {
                "id": item.get("id"),
                "processed_at": datetime.utcnow().isoformat(),
                "original_data": item,
                "status": "processed"
            }
        elif operation == "filter":
            processed_item = item if item.get("value", 0) > 50 else None
        else:
            processed_item = item
        
        if processed_item:
            processed_data.append(processed_item)
        
        progress = (idx + 1) / total * 100 if total > 0 else 100
        self.update_state(
            state='PROGRESS',
            meta={
                'current': idx + 1,
                'total': total,
                'progress': progress,
                'processed_count': len(processed_data)
            }
        )
    
    return {
        "status": "success",
        "operation": operation,
        "original_count": total,
        "processed_count": len(processed_data),
        "data": processed_data,
        "completed_at": datetime.utcnow().isoformat()
    }


@celery_app.task(
    bind=True,
    base=LowPriorityTask,
    name="app.tasks.sample_tasks.email_sending_task"
)
def email_sending_task(self, task_uuid: str, recipients: List[str], subject: str, body: str):
    """
    模拟邮件发送任务（低优先级）
    """
    sent_count = 0
    failed_recipients = []
    total = len(recipients)
    
    for idx, recipient in enumerate(recipients):
        time.sleep(0.5)
        
        if random.random() < 0.1:
            failed_recipients.append(recipient)
        else:
            sent_count += 1
        
        progress = (idx + 1) / total * 100 if total > 0 else 100
        self.update_state(
            state='PROGRESS',
            meta={
                'current': idx + 1,
                'total': total,
                'progress': progress,
                'sent_count': sent_count,
                'failed_count': len(failed_recipients)
            }
        )
    
    return {
        "status": "success" if not failed_recipients else "partial",
        "subject": subject,
        "total_recipients": total,
        "sent_count": sent_count,
        "failed_count": len(failed_recipients),
        "failed_recipients": failed_recipients,
        "completed_at": datetime.utcnow().isoformat()
    }


@celery_app.task(
    bind=True,
    base=BaseTask,
    name="app.tasks.sample_tasks.failure_test_task"
)
def failure_test_task(self, task_uuid: str, fail_count: int = 3):
    """
    测试重试机制的任务
    :param task_uuid: 任务UUID
    :param fail_count: 失败次数
    """
    current_retry = self.request.retries if hasattr(self.request, 'retries') else 0
    
    if current_retry < fail_count:
        raise ValueError(f"Intentional failure for retry testing (attempt {current_retry + 1})")
    
    return {
        "status": "success",
        "message": f"Task succeeded after {current_retry} retries",
        "completed_at": datetime.utcnow().isoformat()
    }


@celery_app.task(
    bind=True,
    base=BaseTask,
    name="app.tasks.sample_tasks.simple_task"
)
def simple_task(self, task_uuid: str, message: str = "Hello"):
    """
    最简单的任务示例
    演示：任务函数只需要关注业务逻辑
    所有横切关注点（状态更新、监控、通知等）都由信号处理器处理
    """
    return {
        "status": "success",
        "message": message,
        "processed_at": datetime.utcnow().isoformat()
    }


TASK_REGISTRY = {
    "long_running_task": long_running_task,
    "data_processing_task": data_processing_task,
    "email_sending_task": email_sending_task,
    "failure_test_task": failure_test_task,
    "simple_task": simple_task,
}
