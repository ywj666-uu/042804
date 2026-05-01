"""
异步 Redis 发布器
用于在同步环境（如 Celery Worker）中安全调用异步 Redis 操作

工作原理：
1. 在同步环境中使用 asyncio.run() 调用异步函数
2. 每次调用都会创建独立的 Redis 连接，避免线程安全问题
3. 操作完成后立即关闭连接，释放资源

注意：
- 这是专门为 Celery Worker 等同步环境设计的
- 在 FastAPI 等异步环境中，应该直接使用 RedisPubSubManager
"""

import asyncio
import json
from typing import Dict, Any, Optional
from datetime import datetime
from redis import asyncio as aioredis

from app.core.config import settings


class AsyncRedisPublisher:
    """
    异步 Redis 发布器
    用于在同步环境中发布消息到 Redis Pub/Sub
    """
    
    CHANNEL_TASK_EVENTS = "task_events"
    CHANNEL_TASK_PREFIX = "task:"
    CHANNEL_USER_PREFIX = "user:"
    
    def __init__(self, redis_url: str = None):
        self._redis_url = redis_url or settings.CELERY_BROKER_URL
    
    def get_task_channel(self, task_uuid: str) -> str:
        return f"{self.CHANNEL_TASK_PREFIX}{task_uuid}"
    
    def get_user_channel(self, user_id: int) -> str:
        return f"{self.CHANNEL_USER_PREFIX}{user_id}"
    
    async def _publish_task_event_async(
        self,
        task_uuid: str,
        event_type: str,
        task_name: str = None,
        status: str = None,
        user_id: int = None,
        extra: Dict[str, Any] = None
    ):
        """
        异步发布任务事件
        每次调用都会创建独立的 Redis 连接
        """
        redis = aioredis.from_url(
            self._redis_url,
            encoding="utf-8",
            decode_responses=True
        )
        
        try:
            message = {
                "type": "task_event",
                "event": event_type,
                "task_uuid": task_uuid,
                "task_name": task_name,
                "status": status,
                "user_id": user_id,
                "timestamp": datetime.utcnow().isoformat(),
                "extra": extra or {}
            }
            
            message_json = json.dumps(message, default=str)
            
            await redis.publish(self.CHANNEL_TASK_EVENTS, message_json)
            
            task_channel = self.get_task_channel(task_uuid)
            await redis.publish(task_channel, message_json)
            
            if user_id is not None:
                user_channel = self.get_user_channel(user_id)
                await redis.publish(user_channel, message_json)
            
            print(f"[Async Redis Publisher] Published event: {event_type} for task {task_uuid}")
            
        finally:
            await redis.close()
    
    def publish_task_event(
        self,
        task_uuid: str,
        event_type: str,
        task_name: str = None,
        status: str = None,
        user_id: int = None,
        extra: Dict[str, Any] = None
    ):
        """
        同步调用异步发布方法
        在同步环境（如 Celery Worker）中使用
        """
        try:
            loop = asyncio.get_event_loop()
            if loop.is_running():
                import threading
                result_container = {}
                
                def run_async():
                    new_loop = asyncio.new_event_loop()
                    asyncio.set_event_loop(new_loop)
                    try:
                        result = new_loop.run_until_complete(
                            self._publish_task_event_async(
                                task_uuid=task_uuid,
                                event_type=event_type,
                                task_name=task_name,
                                status=status,
                                user_id=user_id,
                                extra=extra
                            )
                        )
                        result_container['result'] = result
                    finally:
                        new_loop.close()
                
                thread = threading.Thread(target=run_async)
                thread.start()
                thread.join()
                
                return result_container.get('result')
            else:
                return loop.run_until_complete(
                    self._publish_task_event_async(
                        task_uuid=task_uuid,
                        event_type=event_type,
                        task_name=task_name,
                        status=status,
                        user_id=user_id,
                        extra=extra
                    )
                )
        except RuntimeError:
            new_loop = asyncio.new_event_loop()
            asyncio.set_event_loop(new_loop)
            try:
                return new_loop.run_until_complete(
                    self._publish_task_event_async(
                        task_uuid=task_uuid,
                        event_type=event_type,
                        task_name=task_name,
                        status=status,
                        user_id=user_id,
                        extra=extra
                    )
                )
            finally:
                new_loop.close()
    
    def publish_task_submitted(
        self,
        task_uuid: str,
        task_name: str,
        user_id: int = None,
        celery_task_id: str = None
    ):
        self.publish_task_event(
            task_uuid=task_uuid,
            event_type="submitted",
            task_name=task_name,
            status="PENDING",
            user_id=user_id,
            extra={"celery_task_id": celery_task_id}
        )
    
    def publish_task_started(
        self,
        task_uuid: str,
        task_name: str,
        user_id: int = None
    ):
        self.publish_task_event(
            task_uuid=task_uuid,
            event_type="started",
            task_name=task_name,
            status="PROCESSING",
            user_id=user_id
        )
    
    def publish_task_completed(
        self,
        task_uuid: str,
        task_name: str,
        result: Any = None,
        user_id: int = None
    ):
        self.publish_task_event(
            task_uuid=task_uuid,
            event_type="completed",
            task_name=task_name,
            status="SUCCESS",
            user_id=user_id,
            extra={"result": result}
        )
    
    def publish_task_failed(
        self,
        task_uuid: str,
        task_name: str,
        error: str = None,
        retry_count: int = None,
        user_id: int = None
    ):
        self.publish_task_event(
            task_uuid=task_uuid,
            event_type="failed",
            task_name=task_name,
            status="FAILED",
            user_id=user_id,
            extra={"error": error, "retry_count": retry_count}
        )
    
    def publish_task_cancelled(
        self,
        task_uuid: str,
        task_name: str = None,
        user_id: int = None
    ):
        self.publish_task_event(
            task_uuid=task_uuid,
            event_type="cancelled",
            task_name=task_name,
            status="CANCELLED",
            user_id=user_id
        )
    
    def publish_task_retried(
        self,
        task_uuid: str,
        task_name: str,
        retry_count: int,
        reason: str = None,
        user_id: int = None
    ):
        self.publish_task_event(
            task_uuid=task_uuid,
            event_type="retried",
            task_name=task_name,
            status="PENDING",
            user_id=user_id,
            extra={"retry_count": retry_count, "reason": reason}
        )


async_redis_publisher = AsyncRedisPublisher()
