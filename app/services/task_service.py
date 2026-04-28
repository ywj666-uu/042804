import uuid
from datetime import datetime
from typing import Optional, List, Dict, Any
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func, and_
from sqlalchemy.orm import selectinload

from app.models import Task, TaskStatus, TaskPriority
from app.schemas.task import TaskCreate, TaskUpdate
from app.tasks.sample_tasks import TASK_REGISTRY
from app.core.celery_app import celery_app


class TaskService:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def get_by_id(self, task_id: int) -> Optional[Task]:
        result = await self.db.execute(select(Task).where(Task.id == task_id))
        return result.scalar_one_or_none()

    async def get_by_uuid(self, task_uuid: str) -> Optional[Task]:
        result = await self.db.execute(select(Task).where(Task.uuid == task_uuid))
        return result.scalar_one_or_none()

    async def get_by_celery_task_id(self, celery_task_id: str) -> Optional[Task]:
        result = await self.db.execute(select(Task).where(Task.celery_task_id == celery_task_id))
        return result.scalar_one_or_none()

    async def create(
        self,
        task_create: TaskCreate,
        user_id: Optional[int] = None
    ) -> Task:
        if task_create.function_name not in TASK_REGISTRY:
            raise ValueError(f"未知的任务函数: {task_create.function_name}")
        
        task = Task(
            name=task_create.name,
            description=task_create.description,
            function_name=task_create.function_name,
            status=TaskStatus.PENDING,
            priority=task_create.priority,
            max_retries=task_create.max_retries,
            scheduled_at=task_create.scheduled_at,
            user_id=user_id,
            retry_count=0
        )
        
        if task_create.args:
            task.set_args(task_create.args)
        if task_create.kwargs:
            task.set_kwargs(task_create.kwargs)
        
        self.db.add(task)
        await self.db.commit()
        await self.db.refresh(task)
        
        return task

    async def submit(self, task: Task) -> Task:
        if task.status not in [TaskStatus.PENDING, TaskStatus.FAILED]:
            raise ValueError(f"只有 PENDING 或 FAILED 状态的任务可以提交，当前状态: {task.status}")
        
        task_func = TASK_REGISTRY.get(task.function_name)
        if not task_func:
            raise ValueError(f"未知的任务函数: {task.function_name}")
        
        args = task.get_args()
        kwargs = task.get_kwargs()
        
        all_args = [str(task.uuid)] + list(args)
        
        celery_task = task_func.delay(*all_args, **kwargs)
        
        task.celery_task_id = celery_task.id
        task.status = TaskStatus.PENDING
        
        await self.db.commit()
        await self.db.refresh(task)
        
        return task

    async def create_and_submit(
        self,
        task_create: TaskCreate,
        user_id: Optional[int] = None
    ) -> Task:
        task = await self.create(task_create, user_id)
        task = await self.submit(task)
        return task

    async def cancel(self, task: Task) -> Task:
        if task.status not in [TaskStatus.PENDING, TaskStatus.PROCESSING]:
            raise ValueError(f"只有 PENDING 或 PROCESSING 状态的任务可以取消，当前状态: {task.status}")
        
        if task.celery_task_id:
            try:
                celery_app.control.revoke(task.celery_task_id, terminate=True)
            except Exception:
                pass
        
        task.status = TaskStatus.CANCELLED
        task.cancelled_at = datetime.utcnow()
        
        await self.db.commit()
        await self.db.refresh(task)
        
        return task

    async def retry(self, task: Task) -> Task:
        if task.status not in [TaskStatus.FAILED, TaskStatus.CANCELLED]:
            raise ValueError(f"只有 FAILED 或 CANCELLED 状态的任务可以重试，当前状态: {task.status}")
        
        if task.retry_count >= task.max_retries:
            raise ValueError(f"任务已达到最大重试次数 ({task.max_retries})")
        
        task.status = TaskStatus.PENDING
        task.retry_count += 1
        task.celery_task_id = None
        task.started_at = None
        task.completed_at = None
        task.error_message = None
        task.traceback = None
        task.result = None
        
        await self.db.commit()
        await self.db.refresh(task)
        
        task = await self.submit(task)
        
        return task

    async def update(self, task: Task, task_update: TaskUpdate) -> Task:
        if task.status not in [TaskStatus.PENDING]:
            raise ValueError(f"只有 PENDING 状态的任务可以更新，当前状态: {task.status}")
        
        update_data = task_update.model_dump(exclude_unset=True)
        
        for field, value in update_data.items():
            setattr(task, field, value)
        
        await self.db.commit()
        await self.db.refresh(task)
        
        return task

    async def get_list(
        self,
        page: int = 1,
        size: int = 10,
        status: Optional[TaskStatus] = None,
        user_id: Optional[int] = None,
        priority: Optional[TaskPriority] = None
    ) -> tuple[List[Task], int]:
        query = select(Task)
        count_query = select(func.count(Task.id))
        
        conditions = []
        
        if status:
            conditions.append(Task.status == status)
        if user_id is not None:
            conditions.append(Task.user_id == user_id)
        if priority:
            conditions.append(Task.priority == priority)
        
        if conditions:
            combined_condition = and_(*conditions)
            query = query.where(combined_condition)
            count_query = count_query.where(combined_condition)
        
        total_result = await self.db.execute(count_query)
        total = total_result.scalar()
        
        query = query.offset((page - 1) * size).limit(size)
        query = query.order_by(Task.created_at.desc())
        result = await self.db.execute(query)
        tasks = result.scalars().all()
        
        return list(tasks), total

    async def get_task_status(self, task: Task) -> Dict[str, Any]:
        status_info = {
            "task_uuid": str(task.uuid),
            "status": task.status,
            "celery_task_id": task.celery_task_id,
            "created_at": task.created_at,
            "started_at": task.started_at,
            "completed_at": task.completed_at,
            "retry_count": task.retry_count,
            "max_retries": task.max_retries,
            "duration": task.duration
        }
        
        if task.celery_task_id:
            try:
                celery_result = celery_app.AsyncResult(task.celery_task_id)
                status_info["celery_status"] = celery_result.status
                if celery_result.state == 'PROGRESS':
                    status_info["progress"] = celery_result.info
            except Exception:
                pass
        
        return status_info
