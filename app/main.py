import time
import uuid
from contextlib import asynccontextmanager
from typing import Optional
from fastapi import FastAPI, Request, status, APIRouter
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, PlainTextResponse
from fastapi.exceptions import RequestValidationError
from fastapi.openapi.utils import get_openapi

from app.core.config import settings
from app.core.database import init_db
from app.core.metrics import metrics_collector, get_metrics_content
from app.core.redis_pubsub import redis_pubsub
from app.core.websocket_manager import websocket_manager
from app.routers import auth, tasks, stats, websocket as ws_router

import app.core.celery_signals


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    FastAPI 生命周期管理器
    管理应用启动和关闭时的资源
    """
    await init_db()
    
    if settings.WEBSOCKET_ENABLED:
        await redis_pubsub.initialize()
        
        redis_pubsub.register_handler(
            redis_pubsub.CHANNEL_TASK_EVENTS,
            websocket_manager._handle_redis_message
        )
        
        await redis_pubsub.start_listener([redis_pubsub.CHANNEL_TASK_EVENTS])
        
        print("[Lifespan] Redis Pub/Sub listener started")
    
    yield
    
    if settings.WEBSOCKET_ENABLED:
        await redis_pubsub.close()
        print("[Lifespan] Redis Pub/Sub listener stopped")


app = FastAPI(
    title=settings.APP_NAME,
    version=settings.APP_VERSION,
    description="基于 FastAPI 的异步任务调度与监控系统",
    lifespan=lifespan
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    request_id = str(uuid.uuid4())
    endpoint = request.url.path
    method = request.method
    
    metrics_collector.api_request_started(request_id, endpoint, method)
    
    start_time = time.time()
    response = await call_next(request)
    duration = time.time() - start_time
    
    metrics_collector.api_request_completed(
        request_id,
        endpoint,
        method,
        response.status_code
    )
    
    return response


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        content={
            "detail": exc.errors(),
            "message": "请求参数验证失败"
        }
    )


@app.exception_handler(Exception)
async def general_exception_handler(request: Request, exc: Exception):
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={
            "detail": str(exc) if settings.DEBUG else "服务器内部错误",
            "message": "服务器内部错误"
        }
    )


app.include_router(auth.router, prefix="/api/v1")
app.include_router(tasks.router, prefix="/api/v1")
app.include_router(stats.router, prefix="/api/v1")

app.add_api_websocket_route("/api/v1/ws", ws_router.websocket_endpoint)


if settings.PROMETHEUS_ENABLED:
    @app.get(settings.PROMETHEUS_METRICS_PATH, tags=["监控"])
    async def metrics():
        content, content_type = get_metrics_content()
        return PlainTextResponse(content, media_type=content_type)


@app.get("/", tags=["根路径"])
async def root():
    return {
        "name": settings.APP_NAME,
        "version": settings.APP_VERSION,
        "status": "running",
        "features": {
            "jwt_auth": True,
            "celery_tasks": True,
            "websocket": settings.WEBSOCKET_ENABLED,
            "prometheus": settings.PROMETHEUS_ENABLED,
            "smtp_alerts": settings.SMTP_ENABLED,
            "webhook_alerts": settings.WEBHOOK_ENABLED
        },
        "docs": "/docs",
        "openapi": "/openapi.json",
        "metrics": settings.PROMETHEUS_METRICS_PATH if settings.PROMETHEUS_ENABLED else None,
        "websocket": "/api/v1/ws" if settings.WEBSOCKET_ENABLED else None
    }


@app.get("/health", tags=["健康检查"])
async def health_check():
    websocket_stats = {"status": "disabled"}
    if settings.WEBSOCKET_ENABLED:
        try:
            stats = await websocket_manager.get_connection_stats()
            websocket_stats = {
                "status": "healthy",
                "connections": stats["total_connections"],
                "subscriptions": stats["total_subscriptions"]
            }
        except Exception as e:
            websocket_stats = {"status": "unhealthy", "error": str(e)}
    
    return {
        "status": "healthy",
        "timestamp": time.time(),
        "components": {
            "api": "healthy",
            "database": "healthy",
            "websocket": websocket_stats
        }
    }


def custom_openapi():
    if app.openapi_schema:
        return app.openapi_schema
    
    openapi_schema = get_openapi(
        title=settings.APP_NAME,
        version=settings.APP_VERSION,
        description="""
基于 FastAPI 的异步任务调度与监控系统

## 核心功能

### 1. 用户身份鉴权 (JWT)
- 基于 JWT 的令牌认证
- 支持用户名/邮箱登录
- 角色权限控制（普通用户/管理员）

### 2. 分布式任务队列
- 基于 Celery + Redis 的分布式任务队列
- 多优先级队列（高/中/低）
- 指数退避重试机制
- 死信队列处理

### 3. 任务全生命周期管理
- 创建、提交、取消、重试
- 状态追踪（PENDING → PROCESSING → SUCCESS/FAILED）
- WebSocket 实时状态推送

### 4. 监控与告警
- Prometheus 指标暴露
- SMTP 邮件告警
- Webhook 告警
- 实时监控仪表盘（Grafana）

## 架构改进

### 严格的同步与异步环境分离
1. **Celery Worker（同步环境）**：
   - 通过 Celery 任务队列发送监控任务
   - 监控 Worker 使用异步 Redis 发布器（每次调用创建独立连接）
   - 不阻塞主业务 Worker

2. **FastAPI 应用（异步环境）**：
   - 使用 lifespan 钩子管理 RedisPubSubManager 生命周期
   - 使用 aioredis 连接池
   - 消息监听逻辑封装为后台任务
   - 应用关闭时正确回收资源
        """,
        routes=app.routes,
    )
    
    openapi_schema["components"]["securitySchemes"] = {
        "BearerAuth": {
            "type": "http",
            "scheme": "bearer",
            "bearerFormat": "JWT",
            "description": "在登录后获取 JWT Token，格式为：Bearer <token>"
        }
    }
    
    openapi_schema["security"] = [{"BearerAuth": []}]
    
    app.openapi_schema = openapi_schema
    return app.openapi_schema


app.openapi = custom_openapi
