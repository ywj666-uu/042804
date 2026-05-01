"""
Redis Pub/Sub 管理器
用于 Celery Worker 和 FastAPI 应用之间的跨进程通信

工作原理：
1. Celery Worker（监控任务）：使用同步 Redis 客户端发布消息到 Redis 频道
2. FastAPI 应用：使用异步 Redis 客户端订阅 Redis 频道，接收消息后推送到 WebSocket 客户端

频道命名：
- task_events: 通用任务事件频道
- task:{task_uuid}: 特定任务的事件频道
- user:{user_id}: 特定用户的事件频道
"""

import asyncio
import json
from typing import Dict, Any, Optional, Callable, Set
from datetime import datetime

import redis
from redis import asyncio as aioredis
from redis.asyncio.client import PubSub

from app.core.config import settings


class SyncRedisPublisher:
    """
    同步 Redis 发布器
    用于 Celery Worker 等同步环境中发布消息
    """
    
    CHANNEL_TASK_EVENTS = "task_events"
    CHANNEL_TASK_PREFIX = "task:"
    CHANNEL_USER_PREFIX = "user:"
    
    def __init__(self, redis_url: str = None):
        self._redis_url = redis_url or settings.CELERY_BROKER_URL
        self._redis: Optional[redis.Redis] = None
    
    def _get_redis(self) -> redis.Redis:
        if self._redis is None:
            self._redis = redis.from_url(
                self._redis_url,
                encoding="utf-8",
                decode_responses=True
            )
        return self._redis
    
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
        同步发布任务事件
        用于 Celery Worker 等同步环境
        
        Args:
            task_uuid: 任务 UUID
            event_type: 事件类型 (submitted, started, completed, failed, cancelled, retried)
            task_name: 任务名称
            status: 任务状态
            user_id: 用户 ID
            extra: 额外信息
        """
        r = self._get_redis()
        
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
        
        print(f"[Sync Redis Publisher] Published event: {event_type} for task {task_uuid}")
    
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
    
    def close(self):
        if self._redis:
            self._redis.close()


class RedisPubSubManager:
    """
    异步 Redis 发布订阅管理器
    用于 FastAPI 应用等异步环境中订阅和接收消息
    """
    
    CHANNEL_TASK_EVENTS = "task_events"
    CHANNEL_TASK_PREFIX = "task:"
    CHANNEL_USER_PREFIX = "user:"
    
    def __init__(self):
        self._redis_url = settings.CELERY_BROKER_URL
        self._redis: Optional[aioredis.Redis] = None
        self._pubsub: Optional[PubSub] = None
        self._subscribed_channels: Set[str] = set()
        self._message_handlers: Dict[str, Callable] = {}
        self._running = False
        self._listener_task: Optional[asyncio.Task] = None
    
    async def initialize(self):
        if self._redis is None:
            self._redis = aioredis.from_url(
                self._redis_url,
                encoding="utf-8",
                decode_responses=True
            )
            self._pubsub = self._redis.pubsub()
    
    async def close(self):
        self._running = False
        if self._listener_task:
            self._listener_task.cancel()
            try:
                await self._listener_task
            except asyncio.CancelledError:
                pass
        
        if self._pubsub:
            await self._pubsub.unsubscribe()
            await self._pubsub.close()
        
        if self._redis:
            await self._redis.close()
    
    def get_task_channel(self, task_uuid: str) -> str:
        return f"{self.CHANNEL_TASK_PREFIX}{task_uuid}"
    
    def get_user_channel(self, user_id: int) -> str:
        return f"{self.CHANNEL_USER_PREFIX}{user_id}"
    
    async def publish_task_event(
        self,
        task_uuid: str,
        event_type: str,
        task_name: str = None,
        status: str = None,
        user_id: int = None,
        extra: Dict[str, Any] = None
    ):
        """异步发布任务事件"""
        if self._redis is None:
            await self.initialize()
        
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
        
        await self._redis.publish(self.CHANNEL_TASK_EVENTS, message_json)
        
        task_channel = self.get_task_channel(task_uuid)
        await self._redis.publish(task_channel, message_json)
        
        if user_id is not None:
            user_channel = self.get_user_channel(user_id)
            await self._redis.publish(user_channel, message_json)
        
        print(f"[Async Redis PubSub] Published event: {event_type} for task {task_uuid}")
    
    def register_handler(self, channel: str, handler: Callable):
        self._message_handlers[channel] = handler
    
    async def subscribe(self, channel: str):
        if self._pubsub is None:
            await self.initialize()
        
        if channel not in self._subscribed_channels:
            await self._pubsub.subscribe(channel)
            self._subscribed_channels.add(channel)
            print(f"[Async Redis PubSub] Subscribed to channel: {channel}")
    
    async def unsubscribe(self, channel: str):
        if self._pubsub and channel in self._subscribed_channels:
            await self._pubsub.unsubscribe(channel)
            self._subscribed_channels.discard(channel)
            print(f"[Async Redis PubSub] Unsubscribed from channel: {channel}")
    
    async def _listen_loop(self):
        if self._pubsub is None:
            return
        
        self._running = True
        
        while self._running:
            try:
                message = await self._pubsub.get_message(
                    ignore_subscribe_messages=True,
                    timeout=1.0
                )
                
                if message and message["type"] == "message":
                    channel = message["channel"]
                    data = message["data"]
                    
                    try:
                        if isinstance(data, str):
                            parsed_message = json.loads(data)
                        else:
                            parsed_message = json.loads(data.decode("utf-8"))
                    except (json.JSONDecodeError, AttributeError):
                        parsed_message = None
                    
                    if parsed_message:
                        handler = self._message_handlers.get(channel)
                        if handler:
                            try:
                                if asyncio.iscoroutinefunction(handler):
                                    await handler(parsed_message)
                                else:
                                    handler(parsed_message)
                            except Exception as e:
                                print(f"[Async Redis PubSub] Error handling message: {e}")
            
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"[Async Redis PubSub] Error in listen loop: {e}")
                await asyncio.sleep(1)
    
    async def start_listener(self, channels: list = None):
        if self._redis is None:
            await self.initialize()
        
        channels_to_subscribe = channels or [self.CHANNEL_TASK_EVENTS]
        
        for channel in channels_to_subscribe:
            await self.subscribe(channel)
        
        self._listener_task = asyncio.create_task(self._listen_loop())
        print(f"[Async Redis PubSub] Listener started, subscribed to: {channels_to_subscribe}")


sync_redis_publisher = SyncRedisPublisher()
redis_pubsub = RedisPubSubManager()
