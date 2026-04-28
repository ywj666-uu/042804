import asyncio
import json
from typing import Dict, Set, Optional
from datetime import datetime
from fastapi import WebSocket

from app.core.metrics import metrics_collector
from app.models import Task, TaskStatus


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
    
    async def connect(self, websocket: WebSocket, user_id: Optional[int] = None) -> Connection:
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
                "timestamp": datetime.utcnow().isoformat()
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
    
    async def notify_task_update(self, task: Task, event_type: str, extra: dict = None):
        message = {
            "type": "task_update",
            "event": event_type,
            "task_uuid": str(task.uuid),
            "task_name": task.name,
            "status": task.status.value if hasattr(task.status, 'value') else str(task.status),
            "user_id": task.user_id,
            "timestamp": datetime.utcnow().isoformat(),
            "extra": extra or {}
        }
        
        await self.broadcast_to_task(str(task.uuid), message)
        
        if task.user_id:
            await self.broadcast_to_user(task.user_id, message)
    
    async def notify_task_submitted(self, task: Task):
        await self.notify_task_update(task, "submitted")
    
    async def notify_task_started(self, task: Task):
        await self.notify_task_update(task, "started")
    
    async def notify_task_completed(self, task: Task, result: dict = None):
        await self.notify_task_update(task, "completed", {"result": result})
    
    async def notify_task_failed(self, task: Task, error: str = None):
        await self.notify_task_update(task, "failed", {"error": error})
    
    async def notify_task_cancelled(self, task: Task):
        await self.notify_task_update(task, "cancelled")
    
    async def notify_task_retried(self, task: Task):
        await self.notify_task_update(task, "retried", {"retry_count": task.retry_count})
    
    async def subscribe_to_task(self, connection: Connection, task_uuid: str):
        async with self._lock:
            connection.subscribed_tasks.add(task_uuid)
        
        await self.send_message(
            connection,
            {
                "type": "subscribed",
                "task_uuid": task_uuid,
                "timestamp": datetime.utcnow().isoformat()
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
                "timestamp": datetime.utcnow().isoformat()
            }
        )
    
    async def subscribe_to_all(self, connection: Connection):
        async with self._lock:
            connection.subscribed_all = True
        
        await self.send_message(
            connection,
            {
                "type": "subscribed_all",
                "timestamp": datetime.utcnow().isoformat()
            }
        )
    
    def get_active_connections_count(self) -> int:
        total = 0
        for connections in self.active_connections.values():
            total += len(connections)
        return total


websocket_manager = WebSocketManager()
