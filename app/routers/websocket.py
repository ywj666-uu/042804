import json
import asyncio
from typing import Optional
from fastapi import APIRouter, WebSocket, WebSocketDisconnect, Depends, Query
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials

from app.core.websocket_manager import websocket_manager
from app.core.security import decode_access_token
from app.core.config import settings

router = APIRouter(tags=["WebSocket"])
security = HTTPBearer()


@router.websocket("/ws")
async def websocket_endpoint(
    websocket: WebSocket,
    token: Optional[str] = Query(None, description="JWT Token (可通过 Query 参数传递)")
):
    """
    WebSocket 端点用于实时任务状态推送
    
    连接方式:
    1. 通过 Header: Authorization: Bearer <token>
    2. 通过 Query 参数: ws://host/ws?token=<token>
    
    消息格式:
    订阅任务: {"action": "subscribe", "task_uuid": "xxx"}
    取消订阅: {"action": "unsubscribe", "task_uuid": "xxx"}
    订阅所有: {"action": "subscribe_all"}
    取消订阅所有: {"action": "unsubscribe_all"}
    """
    user_id = None
    
    if token:
        payload = decode_access_token(token)
        if payload:
            user_id = payload.get("user_id")
    
    connection = await websocket_manager.connect(websocket, user_id)
    
    try:
        while True:
            try:
                data = await asyncio.wait_for(
                    websocket.receive_text(),
                    timeout=settings.WEBSOCKET_HEARTBEAT_INTERVAL
                )
                
                message = json.loads(data)
                action = message.get("action")
                
                if action == "subscribe":
                    task_uuid = message.get("task_uuid")
                    if task_uuid:
                        await websocket_manager.subscribe_to_task(connection, task_uuid)
                
                elif action == "unsubscribe":
                    task_uuid = message.get("task_uuid")
                    if task_uuid:
                        await websocket_manager.unsubscribe_from_task(connection, task_uuid)
                
                elif action == "subscribe_all":
                    await websocket_manager.subscribe_to_all(connection)
                
                elif action == "unsubscribe_all":
                    connection.subscribed_all = False
                
                elif action == "ping":
                    await websocket_manager.send_message(
                        connection,
                        {"type": "pong", "timestamp": connection.last_heartbeat.isoformat()}
                    )
            
            except asyncio.TimeoutError:
                await websocket_manager.send_message(
                    connection,
                    {"type": "ping", "message": "heartbeat"}
                )
    
    except WebSocketDisconnect:
        await websocket_manager.disconnect(connection)
    
    except Exception:
        await websocket_manager.disconnect(connection)
