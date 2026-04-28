import time
import random
import asyncio
from datetime import datetime
from typing import Any, Dict, List

from app.core.celery_app import celery_app
from app.core.database import sync_session_maker
from app.models import Task, TaskStatus


def update_task_status(task_uuid: str, status: TaskStatus, **kwargs):
    with sync_session_maker() as session:
        task = session.query(Task).filter(Task.uuid == task_uuid).first()
        if task:
            task.status = status
            for key, value in kwargs.items():
                setattr(task, key, value)
            session.commit()


@celery_app.task(bind=True, name="app.tasks.sample_tasks.long_running_task")
def long_running_task(self, task_uuid: str, duration: int = 10, should_fail: bool = False):
    """
    模拟长时间运行的任务
    :param task_uuid: 任务UUID
    :param duration: 任务持续时间（秒）
    :param should_fail: 是否模拟失败
    """
    update_task_status(task_uuid, TaskStatus.PROCESSING, started_at=datetime.utcnow())
    
    try:
        if should_fail:
            raise ValueError("任务被配置为失败")
        
        total_steps = 10
        for i in range(total_steps):
            time.sleep(duration / total_steps)
            progress = (i + 1) / total_steps * 100
            self.update_state(state='PROGRESS', meta={'current': i + 1, 'total': total_steps, 'progress': progress})
        
        result = {
            "status": "success",
            "duration": duration,
            "completed_at": datetime.utcnow().isoformat(),
            "message": f"任务成功完成，耗时 {duration} 秒"
        }
        
        update_task_status(
            task_uuid, 
            TaskStatus.SUCCESS, 
            completed_at=datetime.utcnow(),
            result=str(result)
        )
        
        return result
        
    except Exception as e:
        update_task_status(
            task_uuid,
            TaskStatus.FAILED,
            completed_at=datetime.utcnow(),
            error_message=str(e),
            traceback=None
        )
        raise


@celery_app.task(bind=True, name="app.tasks.sample_tasks.data_processing_task")
def data_processing_task(self, task_uuid: str, data: List[Dict], operation: str = "transform"):
    """
    模拟数据处理任务
    :param task_uuid: 任务UUID
    :param data: 待处理的数据
    :param operation: 操作类型
    """
    update_task_status(task_uuid, TaskStatus.PROCESSING, started_at=datetime.utcnow())
    
    try:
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
        
        result = {
            "status": "success",
            "operation": operation,
            "original_count": total,
            "processed_count": len(processed_data),
            "data": processed_data,
            "completed_at": datetime.utcnow().isoformat()
        }
        
        update_task_status(
            task_uuid,
            TaskStatus.SUCCESS,
            completed_at=datetime.utcnow(),
            result=str(result)
        )
        
        return result
        
    except Exception as e:
        update_task_status(
            task_uuid,
            TaskStatus.FAILED,
            completed_at=datetime.utcnow(),
            error_message=str(e)
        )
        raise


@celery_app.task(bind=True, name="app.tasks.sample_tasks.email_sending_task")
def email_sending_task(self, task_uuid: str, recipients: List[str], subject: str, body: str):
    """
    模拟邮件发送任务
    """
    update_task_status(task_uuid, TaskStatus.PROCESSING, started_at=datetime.utcnow())
    
    try:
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
        
        result = {
            "status": "success" if not failed_recipients else "partial",
            "subject": subject,
            "total_recipients": total,
            "sent_count": sent_count,
            "failed_count": len(failed_recipients),
            "failed_recipients": failed_recipients,
            "completed_at": datetime.utcnow().isoformat()
        }
        
        update_task_status(
            task_uuid,
            TaskStatus.SUCCESS,
            completed_at=datetime.utcnow(),
            result=str(result)
        )
        
        return result
        
    except Exception as e:
        update_task_status(
            task_uuid,
            TaskStatus.FAILED,
            completed_at=datetime.utcnow(),
            error_message=str(e)
        )
        raise


TASK_REGISTRY = {
    "long_running_task": long_running_task,
    "data_processing_task": data_processing_task,
    "email_sending_task": email_sending_task,
}
