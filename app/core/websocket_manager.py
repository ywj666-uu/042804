"""
WebSocket 管理器（集成 Redis Pub/Sub）

工作流程：
1. Celery Worker → Redis Pub/Sub → 发布任务事件
2. FastAPI 应用 → Redis Pub/Sub → 订阅任务事件
3. WebSocket 管理器 → 收到事件后推送给 WebSocket 客户端
"""

import asyncio
import json
from typing import Dict, Set, Optional
from datetime import datetime
from fastapi import WebSocket

from app.core.metrics import metrics_collector
from app.core.redis_pubsub import redis_pubsub


class Connection:
    def __init__(self, websocket: WebSocket, user_id: Optional[int] = None):
        self.websocket = websocket
        self.user_id = user_id
        self.subscribed_tasks: Set[str] = set()
        self.subscribed_all: bool = False
        self.last_heartbeat: datetime = datetime.utcnow()


class WebSocketManager:
    def __init__(self):
        self.active_connections: Dict[int, Set[Connection]] = {}
        self._lock = asyncio.Lock()
        self._initialized = False
    
    async def initialize(self):
        """
        初始化：注册 Redis Pub/Sub 消息处理器
        """
        if self._initialized:
            return
        
        redis_pubsub.register_handler(
            redis_pubsub.CHANNEL_TASK_EVENTS,
            self._handle_redis_message
        )
        
        await redis_pubsub.start_listener([redis_pubsub.CHANNEL_TASK_EVENTS])
        self._initialized = True
        print("[WebSocketManager] Initialized with Redis Pub/Sub")
    
    async def connect(self, websocket: WebSocket, user_id: Optional[int] = None) -> Connection:
        if not self._initialized:
            await self.initialize()
        
        await websocket.accept()
        connection = Connection(websocket, user_id)
        
        async with self._lock:
            if user_id not in self.active_connections:
                self.active_connections[user_id] = set()
            self.active_connections[user_id].add(connection)
        
        metrics_collector.websocket_connection_added()
        
        await self.send_message(
            connection,
            {
                "type": "connected",
                "user_id": user_id,
                "timestamp": datetime.utcnow().isoformat(),
                "message": "WebSocket 连接成功，可接收实时任务状态更新"
            }
        )
        
        return connection
    
    async def disconnect(self, connection: Connection):
        async with self._lock:
            if connection.user_id in self.active_connections:
                self.active_connections[connection.user_id].discard(connection)
                if not self.active_connections[connection.user_id]:
                    del self.active_connections[connection.user_id]
        
        metrics_collector.websocket_connection_removed()
    
    async def send_message(self, connection: Connection, message: dict):
        try:
            await connection.websocket.send_text(json.dumps(message, default=str))
        except Exception:
            await self.disconnect(connection)
    
    async def broadcast_to_user(self, user_id: int, message: dict):
        async with self._lock:
            if user_id in self.active_connections:
                connections = list(self.active_connections[user_id])
                for connection in connections:
                    if connection.subscribed_all:
                        await self.send_message(connection, message)
    
    async def broadcast_to_task(self, task_uuid: str, message: dict):
        async with self._lock:
            for user_connections in self.active_connections.values():
                for connection in user_connections:
                    if connection.subscribed_all or task_uuid in connection.subscribed_tasks:
                        await self.send_message(connection, message)
    
    async def broadcast_to_all(self, message: dict):
        async with self._lock:
            for user_connections in self.active_connections.values():
                for connection in list(user_connections):
                    await self.send_message(connection, message)
    
    async def _handle_redis_message(self, message: dict):
        """
        处理从 Redis Pub/Sub 收到的消息
        自动推送给相关的 WebSocket 客户端
        
        Message 格式：
        {
            "type": "task_event",
            "event": "submitted" | "started" | "completed" | "failed" | "cancelled" | "retried",
            "task_uuid": "xxxx",
            "task_name": "xxx",
            "status": "PENDING" | "PROCESSING" | "SUCCESS" | "FAILED" | "CANCELLED",
            "user_id": 123,
            "timestamp": "2024-01-01T00:00:00",
            "extra": { ... }
        }
        """
        message_type = message.get("type")
        
        if message_type == "task_event":
            task_uuid = message.get("task_uuid")
            user_id = message.get("user_id")
            
            websocket_message = {
                "type": "task_update",
                "event": message.get("event"),
                "task_uuid": task_uuid,
                "task_name": message.get("task_name"),
                "status": message.get("status"),
                "user_id": user_id,
                "timestamp": message.get("timestamp"),
                "extra": message.get("extra", {})
            }
            
            if task_uuid:
                await self.broadcast_to_task(task_uuid, websocket_message)
            
            if user_id is not None:
                await self.broadcast_to_user(user_id, websocket_message)
                
            print(f"[WebSocketManager] Broadcasted event: {message.get('event')} for task {task_uuid}")
    
    async def subscribe_to_task(self, connection: Connection, task_uuid: str):
        async with self._lock:
            connection.subscribed_tasks.add(task_uuid)
        
        await self.send_message(
            connection,
            {
                "type": "subscribed",
                "task_uuid": task_uuid,
                "timestamp": datetime.utcnow().isoformat(),
                "message": f"已订阅任务 {task_uuid} 的实时状态更新"
            }
        )
    
    async def unsubscribe_from_task(self, connection: Connection, task_uuid: str):
        async with self._lock:
            connection.subscribed_tasks.discard(task_uuid)
        
        await self.send_message(
            connection,
            {
                "type": "unsubscribed",
                "task_uuid": task_uuid,
                "timestamp": datetime.utcnow().isoformat(),
                "message": f"已取消订阅任务 {task_uuid}"
            }
        )
    
    async def subscribe_to_all(self, connection: Connection):
        async with self._lock:
            connection.subscribed_all = True
        
        await self.send_message(
            connection,
            {
                "type": "subscribed_all",
                "timestamp": datetime.utcnow().isoformat(),
                "message": "已订阅所有任务的实时状态更新"
            }
        )
    
    def get_active_connections_count(self) -> int:
        total = 0
        for connections in self.active_connections.values():
            total += len(connections)
        return total
    
    async def get_connection_stats(self) -> dict:
        """获取连接统计信息"""
        total_connections = 0
        total_subscriptions = 0
        
        async with self._lock:
            for user_id, connections in self.active_connections.items():
                total_connections += len(connections)
                for conn in connections:
                    total_subscriptions += len(conn.subscribed_tasks)
        
        return {
            "total_connections": total_connections,
            "total_subscriptions": total_subscriptions,
            "timestamp": datetime.utcnow().isoformat()
        }


websocket_manager = WebSocketManager()
