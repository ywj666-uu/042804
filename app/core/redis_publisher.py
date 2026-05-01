"""
同步 Redis 发布器（带连接池）
用于 Celery Worker 中发布消息到 Redis Pub/Sub

设计原则：
1. 完全同步，不涉及任何异步事件循环
2. 使用连接池，复用连接，提高性能
3. 线程安全，可以被多个 Celery 任务共享
4. 利用 Celery 的任务重试机制保证可靠性

工作流程：
1. 业务 Worker 触发信号，发送监控任务到 monitoring 队列
2. 监控 Worker 消费监控任务
3. 监控任务使用同步 Redis 发布器发布消息
4. FastAPI 应用订阅 Redis 频道，接收消息后推送到 WebSocket 客户端
"""

import json
from typing import Dict, Any, Optional
from datetime import datetime
import redis
from redis.connection import ConnectionPool

from app.core.config import settings


class RedisPublisher:
    """
    同步 Redis 发布器
    使用连接池，完全同步，线程安全
    """
    
    CHANNEL_TASK_EVENTS = "task_events"
    CHANNEL_TASK_PREFIX = "task:"
    CHANNEL_USER_PREFIX = "user:"
    
    _instance: Optional['RedisPublisher'] = None
    _pool: Optional[ConnectionPool] = None
    
    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance
    
    @classmethod
    def get_connection_pool(cls) -> ConnectionPool:
        """
        获取 Redis 连接池（单例）
        连接池是线程安全的，可以被多个 Celery 任务共享
        """
        if cls._pool is None:
            cls._pool = ConnectionPool.from_url(
                settings.CELERY_BROKER_URL,
                max_connections=20,
                socket_timeout=5,
                socket_connect_timeout=5,
                retry_on_timeout=True,
                encoding="utf-8",
                decode_responses=True
            )
        return cls._pool
    
    def __init__(self):
        self._pool = self.get_connection_pool()
    
    def get_redis_client(self) -> redis.Redis:
        """
        从连接池获取一个 Redis 客户端
        用完后不需要手动关闭，连接会自动归还给连接池
        """
        return redis.Redis(connection_pool=self._pool)
    
    def get_task_channel(self, task_uuid: str) -> str:
        return f"{self.CHANNEL_TASK_PREFIX}{task_uuid}"
    
    def get_user_channel(self, user_id: int) -> str:
        return f"{self.CHANNEL_USER_PREFIX}{user_id}"
    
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
        发布任务事件到 Redis Pub/Sub
        
        完全同步，不涉及任何异步事件循环
        使用连接池，性能高，线程安全
        
        Args:
            task_uuid: 任务 UUID
            event_type: 事件类型 (submitted, started, completed, failed, cancelled, retried)
            task_name: 任务名称
            status: 任务状态
            user_id: 用户 ID
            extra: 额外信息
        """
        r = self.get_redis_client()
        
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
            
            r.publish(self.CHANNEL_TASK_EVENTS, message_json)
            
            task_channel = self.get_task_channel(task_uuid)
            r.publish(task_channel, message_json)
            
            if user_id is not None:
                user_channel = self.get_user_channel(user_id)
                r.publish(user_channel, message_json)
            
            print(f"[Redis Publisher] Published event: {event_type} for task {task_uuid}")
            
        except Exception as e:
            print(f"[Redis Publisher] Failed to publish event: {e}")
            raise
    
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
    
    @classmethod
    def close_pool(cls):
        """
        关闭连接池
        应该在应用关闭时调用
        """
        if cls._pool is not None:
            cls._pool.disconnect()
            cls._pool = None


redis_publisher = RedisPublisher()
