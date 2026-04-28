from typing import Optional
from fastapi import APIRouter, Depends, HTTPException, status, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_async_session
from app.core.security import get_current_active_user, get_current_superuser
from app.models import User, TaskStatus, TaskPriority
from app.schemas.task import (
    TaskCreate, TaskUpdate, TaskResponse, TaskListResponse,
    TaskStatusResponse, TaskCancelResponse, TaskRetryResponse
)
from app.schemas.auth import MessageResponse
from app.services.task_service import TaskService

router = APIRouter(prefix="/tasks", tags=["任务管理"])


@router.post("/", response_model=TaskResponse, status_code=status.HTTP_201_CREATED)
async def create_task(
    task_create: TaskCreate,
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_async_session)
):
    task_service = TaskService(db)
    try:
        task = await task_service.create(task_create, user_id=current_user.id)
        return task
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(e)
        )


@router.post("/submit", response_model=TaskResponse)
async def create_and_submit_task(
    task_create: TaskCreate,
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_async_session)
):
    task_service = TaskService(db)
    try:
        task = await task_service.create_and_submit(task_create, user_id=current_user.id)
        return task
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(e)
        )


@router.post("/{task_uuid}/submit", response_model=TaskResponse)
async def submit_task(
    task_uuid: str,
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_async_session)
):
    task_service = TaskService(db)
    task = await task_service.get_by_uuid(task_uuid)
    
    if not task:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="任务不存在"
        )
    
    if not current_user.is_superuser and task.user_id != current_user.id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="没有权限操作此任务"
        )
    
    try:
        task = await task_service.submit(task)
        return task
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(e)
        )


@router.post("/{task_uuid}/cancel", response_model=TaskCancelResponse)
async def cancel_task(
    task_uuid: str,
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_async_session)
):
    task_service = TaskService(db)
    task = await task_service.get_by_uuid(task_uuid)
    
    if not task:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="任务不存在"
        )
    
    if not current_user.is_superuser and task.user_id != current_user.id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="没有权限操作此任务"
        )
    
    try:
        task = await task_service.cancel(task)
        return TaskCancelResponse(
            task_uuid=str(task.uuid),
            status=task.status,
            message="任务已取消"
        )
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(e)
        )


@router.post("/{task_uuid}/retry", response_model=TaskRetryResponse)
async def retry_task(
    task_uuid: str,
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_async_session)
):
    task_service = TaskService(db)
    task = await task_service.get_by_uuid(task_uuid)
    
    if not task:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="任务不存在"
        )
    
    if not current_user.is_superuser and task.user_id != current_user.id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="没有权限操作此任务"
        )
    
    try:
        task = await task_service.retry(task)
        return TaskRetryResponse(
            task_uuid=str(task.uuid),
            status=task.status,
            new_task_uuid=str(task.uuid),
            message=f"任务已重试，当前重试次数: {task.retry_count}"
        )
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(e)
        )


@router.get("/", response_model=TaskListResponse)
async def list_tasks(
    page: int = Query(1, ge=1, description="页码"),
    size: int = Query(10, ge=1, le=100, description="每页数量"),
    status: Optional[TaskStatus] = Query(None, description="任务状态过滤"),
    priority: Optional[TaskPriority] = Query(None, description="任务优先级过滤"),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_async_session)
):
    task_service = TaskService(db)
    
    user_id = None if current_user.is_superuser else current_user.id
    
    tasks, total = await task_service.get_list(
        page=page,
        size=size,
        status=status,
        user_id=user_id,
        priority=priority
    )
    
    total_pages = (total + size - 1) // size if size > 0 else 0
    
    return TaskListResponse(
        items=tasks,
        total=total,
        page=page,
        size=size,
        total_pages=total_pages
    )


@router.get("/{task_uuid}", response_model=TaskResponse)
async def get_task(
    task_uuid: str,
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_async_session)
):
    task_service = TaskService(db)
    task = await task_service.get_by_uuid(task_uuid)
    
    if not task:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="任务不存在"
        )
    
    if not current_user.is_superuser and task.user_id != current_user.id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="没有权限查看此任务"
        )
    
    return task


@router.get("/{task_uuid}/status", response_model=TaskStatusResponse)
async def get_task_status(
    task_uuid: str,
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_async_session)
):
    task_service = TaskService(db)
    task = await task_service.get_by_uuid(task_uuid)
    
    if not task:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="任务不存在"
        )
    
    if not current_user.is_superuser and task.user_id != current_user.id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="没有权限查看此任务"
        )
    
    return TaskStatusResponse(
        task_uuid=str(task.uuid),
        status=task.status,
        message=f"任务当前状态: {task.status}"
    )


@router.put("/{task_uuid}", response_model=TaskResponse)
async def update_task(
    task_uuid: str,
    task_update: TaskUpdate,
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_async_session)
):
    task_service = TaskService(db)
    task = await task_service.get_by_uuid(task_uuid)
    
    if not task:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="任务不存在"
        )
    
    if not current_user.is_superuser and task.user_id != current_user.id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="没有权限操作此任务"
        )
    
    try:
        task = await task_service.update(task, task_update)
        return task
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(e)
        )


@router.delete("/{task_uuid}", response_model=MessageResponse)
async def delete_task(
    task_uuid: str,
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_async_session)
):
    task_service = TaskService(db)
    task = await task_service.get_by_uuid(task_uuid)
    
    if not task:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="任务不存在"
        )
    
    if not current_user.is_superuser and task.user_id != current_user.id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="没有权限操作此任务"
        )
    
    if task.status == TaskStatus.PROCESSING:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="处理中的任务无法删除"
        )
    
    await db.delete(task)
    await db.commit()
    
    return MessageResponse(message="任务已删除")
