from datetime import datetime, timedelta
from typing import Optional, List
from fastapi import APIRouter, Depends, HTTPException, status, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_async_session
from app.core.security import get_current_active_user, get_current_superuser
from app.models import User
from app.schemas.stats import TaskStatistics, DailyStatistics, StatisticsResponse, UserStatistics
from app.services.stats_service import StatsService

router = APIRouter(prefix="/stats", tags=["统计分析"])


@router.get("/overview", response_model=StatisticsResponse)
async def get_statistics_overview(
    days: int = Query(7, ge=1, le=90, description="统计天数"),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_async_session)
):
    stats_service = StatsService(db)
    
    user_id = None if current_user.is_superuser else current_user.id
    
    overall_data = await stats_service.get_overall_statistics(user_id=user_id)
    daily_data = await stats_service.get_daily_statistics(days=days, user_id=user_id)
    
    end_date = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
    start_date = end_date - timedelta(days=days)
    
    return StatisticsResponse(
        overall=TaskStatistics(**overall_data),
        daily=[DailyStatistics(**d) for d in daily_data],
        period_start=start_date,
        period_end=end_date
    )


@router.get("/tasks", response_model=TaskStatistics)
async def get_task_statistics(
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_async_session)
):
    stats_service = StatsService(db)
    
    user_id = None if current_user.is_superuser else current_user.id
    overall_data = await stats_service.get_overall_statistics(user_id=user_id)
    
    return TaskStatistics(**overall_data)


@router.get("/daily", response_model=List[DailyStatistics])
async def get_daily_statistics(
    days: int = Query(7, ge=1, le=90, description="统计天数"),
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_async_session)
):
    stats_service = StatsService(db)
    
    user_id = None if current_user.is_superuser else current_user.id
    daily_data = await stats_service.get_daily_statistics(days=days, user_id=user_id)
    
    return [DailyStatistics(**d) for d in daily_data]


@router.get("/me", response_model=UserStatistics)
async def get_my_statistics(
    current_user: User = Depends(get_current_active_user),
    db: AsyncSession = Depends(get_async_session)
):
    stats_service = StatsService(db)
    
    try:
        user_stats = await stats_service.get_user_statistics(user_id=current_user.id)
        return UserStatistics(**user_stats)
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(e)
        )


@router.get("/users/top", response_model=List[UserStatistics])
async def get_top_users(
    limit: int = Query(10, ge=1, le=100, description="返回前N个用户"),
    current_user: User = Depends(get_current_superuser),
    db: AsyncSession = Depends(get_async_session)
):
    stats_service = StatsService(db)
    
    top_users = await stats_service.get_top_users(limit=limit)
    
    return [UserStatistics(**u) for u in top_users]


@router.get("/users/{user_id}", response_model=UserStatistics)
async def get_user_statistics_by_id(
    user_id: int,
    current_user: User = Depends(get_current_superuser),
    db: AsyncSession = Depends(get_async_session)
):
    stats_service = StatsService(db)
    
    try:
        user_stats = await stats_service.get_user_statistics(user_id=user_id)
        return UserStatistics(**user_stats)
    except ValueError as e:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(e)
        )
