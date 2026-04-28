import uuid
from datetime import datetime
from typing import Optional, Dict, Any
from sqlalchemy import Column, String, DateTime, Integer, ForeignKey, Text, Enum as SQLEnum
from sqlalchemy.orm import relationship
from sqlalchemy.dialects.sqlite import JSON
from app.core.database import Base
from app.models.enums import TaskStatus, TaskPriority
import json


class Task(Base):
    __tablename__ = "tasks"

    id = Column(Integer, primary_key=True, autoincrement=True)
    uuid = Column(String(36), unique=True, default=lambda: str(uuid.uuid4()), index=True)
    celery_task_id = Column(String(255), unique=True, nullable=True, index=True)
    
    name = Column(String(100), nullable=False)
    description = Column(Text, nullable=True)
    status = Column(SQLEnum(TaskStatus), default=TaskStatus.PENDING, index=True, nullable=False)
    priority = Column(SQLEnum(TaskPriority), default=TaskPriority.MEDIUM, nullable=False)
    
    function_name = Column(String(255), nullable=False)
    args = Column(Text, nullable=True)
    kwargs = Column(Text, nullable=True)
    
    result = Column(Text, nullable=True)
    error_message = Column(Text, nullable=True)
    traceback = Column(Text, nullable=True)
    
    scheduled_at = Column(DateTime, nullable=True)
    started_at = Column(DateTime, nullable=True)
    completed_at = Column(DateTime, nullable=True)
    cancelled_at = Column(DateTime, nullable=True)
    
    retry_count = Column(Integer, default=0)
    max_retries = Column(Integer, default=3)
    
    user_id = Column(Integer, ForeignKey("users.id"), nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    owner = relationship("User", back_populates="tasks")

    @property
    def duration(self) -> Optional[float]:
        if self.started_at and self.completed_at:
            return (self.completed_at - self.started_at).total_seconds()
        return None

    def get_args(self) -> list:
        if self.args:
            return json.loads(self.args)
        return []

    def set_args(self, args: list):
        self.args = json.dumps(args)

    def get_kwargs(self) -> Dict[str, Any]:
        if self.kwargs:
            return json.loads(self.kwargs)
        return {}

    def set_kwargs(self, kwargs: Dict[str, Any]):
        self.kwargs = json.dumps(kwargs)

    def get_result(self) -> Any:
        if self.result:
            return json.loads(self.result)
        return None

    def set_result(self, result: Any):
        self.result = json.dumps(result)

    def __repr__(self):
        return f"<Task {self.uuid} - {self.name} ({self.status})>"
