from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func, and_, case

from app.models import Task, TaskStatus, User


class StatsService:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def get_overall_statistics(self, user_id: Optional[int] = None) -> Dict[str, Any]:
        base_query = select(Task)
        count_query = select(func.count(Task.id))
        
        if user_id is not None:
            base_query = base_query.where(Task.user_id == user_id)
            count_query = count_query.where(Task.user_id == user_id)
        
        total_result = await self.db.execute(count_query)
        total = total_result.scalar() or 0
        
        status_counts = {}
        for status in TaskStatus:
            query = select(func.count(Task.id)).where(Task.status == status)
            if user_id is not None:
                query = query.where(Task.user_id == user_id)
            result = await self.db.execute(query)
            status_counts[status.value] = result.scalar() or 0
        
        success_count = status_counts.get(TaskStatus.SUCCESS.value, 0)
        completed_count = success_count + status_counts.get(TaskStatus.FAILED.value, 0)
        success_rate = (success_count / completed_count * 100) if completed_count > 0 else 0.0
        
        duration_query = select(Task).where(
            Task.status == TaskStatus.SUCCESS,
            Task.started_at.isnot(None),
            Task.completed_at.isnot(None)
        )
        if user_id is not None:
            duration_query = duration_query.where(Task.user_id == user_id)
        
        result = await self.db.execute(duration_query)
        completed_tasks = result.scalars().all()
        
        durations = []
        for task in completed_tasks:
            if task.duration is not None:
                durations.append(task.duration)
        
        avg_duration = sum(durations) / len(durations) if durations else None
        max_duration = max(durations) if durations else None
        min_duration = min(durations) if durations else None
        
        return {
            "total_tasks": total,
            "pending_tasks": status_counts.get(TaskStatus.PENDING.value, 0),
            "processing_tasks": status_counts.get(TaskStatus.PROCESSING.value, 0),
            "success_tasks": success_count,
            "failed_tasks": status_counts.get(TaskStatus.FAILED.value, 0),
            "cancelled_tasks": status_counts.get(TaskStatus.CANCELLED.value, 0),
            "success_rate": round(success_rate, 2),
            "avg_duration": round(avg_duration, 2) if avg_duration else None,
            "max_duration": round(max_duration, 2) if max_duration else None,
            "min_duration": round(min_duration, 2) if min_duration else None
        }

    async def get_daily_statistics(
        self,
        days: int = 7,
        user_id: Optional[int] = None
    ) -> List[Dict[str, Any]]:
        end_date = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
        start_date = end_date - timedelta(days=days)
        
        daily_stats = []
        
        for i in range(days):
            current_date = start_date + timedelta(days=i)
            next_date = current_date + timedelta(days=1)
            
            base_condition = and_(
                Task.created_at >= current_date,
                Task.created_at < next_date
            )
            if user_id is not None:
                base_condition = and_(base_condition, Task.user_id == user_id)
            
            total_query = select(func.count(Task.id)).where(base_condition)
            total_result = await self.db.execute(total_query)
            total = total_result.scalar() or 0
            
            success_condition = and_(
                base_condition,
                Task.status == TaskStatus.SUCCESS
            )
            success_query = select(func.count(Task.id)).where(success_condition)
            success_result = await self.db.execute(success_query)
            success_count = success_result.scalar() or 0
            
            failed_condition = and_(
                base_condition,
                Task.status == TaskStatus.FAILED
            )
            failed_query = select(func.count(Task.id)).where(failed_condition)
            failed_result = await self.db.execute(failed_query)
            failed_count = failed_result.scalar() or 0
            
            completed_count = success_count + failed_count
            success_rate = (success_count / completed_count * 100) if completed_count > 0 else 0.0
            
            duration_condition = and_(
                base_condition,
                Task.status == TaskStatus.SUCCESS,
                Task.started_at.isnot(None),
                Task.completed_at.isnot(None)
            )
            duration_query = select(Task).where(duration_condition)
            duration_result = await self.db.execute(duration_query)
            duration_tasks = duration_result.scalars().all()
            
            durations = [t.duration for t in duration_tasks if t.duration is not None]
            avg_duration = sum(durations) / len(durations) if durations else None
            
            daily_stats.append({
                "date": current_date,
                "total_tasks": total,
                "success_tasks": success_count,
                "failed_tasks": failed_count,
                "success_rate": round(success_rate, 2),
                "avg_duration": round(avg_duration, 2) if avg_duration else None
            })
        
        return daily_stats

    async def get_user_statistics(self, user_id: int) -> Dict[str, Any]:
        user_query = select(User).where(User.id == user_id)
        user_result = await self.db.execute(user_query)
        user = user_result.scalar_one_or_none()
        
        if not user:
            raise ValueError("用户不存在")
        
        overall = await self.get_overall_statistics(user_id=user_id)
        
        last_activity_query = select(func.max(Task.updated_at)).where(Task.user_id == user_id)
        last_activity_result = await self.db.execute(last_activity_query)
        last_active = last_activity_result.scalar()
        
        return {
            "user_id": user.id,
            "username": user.username,
            "total_tasks": overall["total_tasks"],
            "success_rate": overall["success_rate"],
            "avg_duration": overall["avg_duration"],
            "last_active": last_active
        }

    async def get_top_users(self, limit: int = 10) -> List[Dict[str, Any]]:
        query = select(
            Task.user_id,
            func.count(Task.id).label("total_tasks"),
            func.sum(case((Task.status == TaskStatus.SUCCESS, 1), else_=0)).label("success_tasks"),
            func.max(Task.updated_at).label("last_active")
        ).where(Task.user_id.isnot(None)).group_by(Task.user_id).order_by(
            func.count(Task.id).desc()
        ).limit(limit)
        
        result = await self.db.execute(query)
        rows = result.all()
        
        top_users = []
        for row in rows:
            total = row.total_tasks or 0
            success = row.success_tasks or 0
            success_rate = (success / total * 100) if total > 0 else 0.0
            
            user_query = select(User).where(User.id == row.user_id)
            user_result = await self.db.execute(user_query)
            user = user_result.scalar_one_or_none()
            
            if user:
                top_users.append({
                    "user_id": user.id,
                    "username": user.username,
                    "total_tasks": total,
                    "success_rate": round(success_rate, 2),
                    "last_active": row.last_active
                })
        
        return top_users
