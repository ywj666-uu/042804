import uuid
from datetime import datetime
from typing import Optional, Dict, Any, List
from pydantic import BaseModel, Field, ConfigDict
from app.models.enums import TaskStatus, TaskPriority


class TaskBase(BaseModel):
    name: str = Field(..., min_length=1, max_length=100, description="任务名称")
    description: Optional[str] = Field(None, description="任务描述")
    priority: TaskPriority = Field(default=TaskPriority.MEDIUM, description="任务优先级")
    max_retries: int = Field(default=3, ge=0, le=10, description="最大重试次数")
    scheduled_at: Optional[datetime] = Field(None, description="计划执行时间")


class TaskCreate(TaskBase):
    function_name: str = Field(..., description="要执行的任务函数名称")
    args: Optional[List[Any]] = Field(default_factory=list, description="位置参数")
    kwargs: Optional[Dict[str, Any]] = Field(default_factory=dict, description="关键字参数")


class TaskUpdate(BaseModel):
    name: Optional[str] = Field(None, min_length=1, max_length=100)
    description: Optional[str] = None
    priority: Optional[TaskPriority] = None
    max_retries: Optional[int] = Field(None, ge=0, le=10)


class TaskResponse(TaskBase):
    id: int
    uuid: str
    celery_task_id: Optional[str]
    function_name: str
    status: TaskStatus
    result: Optional[Any] = None
    error_message: Optional[str] = None
    retry_count: int
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    cancelled_at: Optional[datetime] = None
    user_id: Optional[int] = None
    created_at: datetime
    updated_at: datetime
    duration: Optional[float] = None

    model_config = ConfigDict(from_attributes=True)


class TaskListResponse(BaseModel):
    items: List[TaskResponse]
    total: int
    page: int
    size: int
    total_pages: int

    model_config = ConfigDict(from_attributes=True)


class TaskStatusResponse(BaseModel):
    task_uuid: str
    status: TaskStatus
    message: str


class TaskCancelResponse(BaseModel):
    task_uuid: str
    status: TaskStatus
    message: str


class TaskRetryResponse(BaseModel):
    task_uuid: str
    status: TaskStatus
    new_task_uuid: Optional[str] = None
    message: str
