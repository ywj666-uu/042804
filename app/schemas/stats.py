from datetime import datetime
from typing import Dict, Any, Optional
from pydantic import BaseModel, Field


class TaskStatistics(BaseModel):
    total_tasks: int = Field(0, description="总任务数")
    pending_tasks: int = Field(0, description="待处理任务数")
    processing_tasks: int = Field(0, description="处理中任务数")
    success_tasks: int = Field(0, description="成功任务数")
    failed_tasks: int = Field(0, description="失败任务数")
    cancelled_tasks: int = Field(0, description="已取消任务数")
    success_rate: float = Field(0.0, description="成功率")
    avg_duration: Optional[float] = Field(None, description="平均执行耗时（秒）")
    max_duration: Optional[float] = Field(None, description="最大执行耗时（秒）")
    min_duration: Optional[float] = Field(None, description="最小执行耗时（秒）")


class DailyStatistics(BaseModel):
    date: datetime
    total_tasks: int
    success_tasks: int
    failed_tasks: int
    success_rate: float
    avg_duration: Optional[float]


class StatisticsResponse(BaseModel):
    overall: TaskStatistics
    daily: list[DailyStatistics] = Field(default_factory=list)
    period_start: datetime
    period_end: datetime


class UserStatistics(BaseModel):
    user_id: int
    username: str
    total_tasks: int
    success_rate: float
    avg_duration: Optional[float]
    last_active: Optional[datetime]
