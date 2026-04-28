import asyncio
import aiohttp
import aiosmtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from typing import List, Optional, Dict, Any
from datetime import datetime
import json

from app.core.config import settings
from app.models import Task


class BaseAlertChannel:
    async def send_alert(self, alert_type: str, message: str, context: dict = None) -> bool:
        raise NotImplementedError


class SMTPAlertChannel(BaseAlertChannel):
    def __init__(self):
        self.enabled = settings.SMTP_ENABLED
        self.host = settings.SMTP_HOST
        self.port = settings.SMTP_PORT
        self.username = settings.SMTP_USERNAME
        self.password = settings.SMTP_PASSWORD
        self.use_tls = settings.SMTP_USE_TLS
        self.from_email = settings.SMTP_FROM_EMAIL
        self.recipients = settings.SMTP_ALERT_RECIPIENTS
    
    async def send_alert(self, alert_type: str, message: str, context: dict = None) -> bool:
        if not self.enabled or not self.recipients:
            return False
        
        try:
            msg = MIMEMultipart()
            msg["From"] = self.from_email
            msg["To"] = ", ".join(self.recipients)
            msg["Subject"] = f"[{alert_type}] Task Scheduler Alert"
            
            body = self._build_email_body(alert_type, message, context)
            msg.attach(MIMEText(body, "plain", "utf-8"))
            
            await aiosmtplib.send(
                msg,
                hostname=self.host,
                port=self.port,
                username=self.username,
                password=self.password,
                use_tls=self.use_tls
            )
            
            return True
        except Exception as e:
            print(f"SMTP alert failed: {e}")
            return False
    
    def _build_email_body(self, alert_type: str, message: str, context: dict = None) -> str:
        lines = [
            f"Task Scheduler Alert",
            f"====================",
            f"",
            f"Alert Type: {alert_type}",
            f"Timestamp: {datetime.utcnow().isoformat()}",
            f"",
            f"Message:",
            f"{message}",
            f"",
        ]
        
        if context:
            lines.append("Context:")
            for key, value in context.items():
                lines.append(f"  {key}: {value}")
        
        lines.extend([
            f"",
            f"--",
            f"Task Scheduler System"
        ])
        
        return "\n".join(lines)


class WebhookAlertChannel(BaseAlertChannel):
    def __init__(self):
        self.enabled = settings.WEBHOOK_ENABLED
        self.urls = settings.WEBHOOK_URLS
        self.timeout = settings.WEBHOOK_TIMEOUT
        self.retry_count = settings.WEBHOOK_RETRY_COUNT
    
    async def send_alert(self, alert_type: str, message: str, context: dict = None) -> bool:
        if not self.enabled or not self.urls:
            return False
        
        payload = {
            "alert_type": alert_type,
            "message": message,
            "timestamp": datetime.utcnow().isoformat(),
            "context": context or {}
        }
        
        success = False
        async with aiohttp.ClientSession() as session:
            for url in self.urls:
                result = await self._send_to_url(session, url, payload)
                if result:
                    success = True
        
        return success
    
    async def _send_to_url(self, session: aiohttp.ClientSession, url: str, payload: dict) -> bool:
        for attempt in range(self.retry_count):
            try:
                async with session.post(
                    url,
                    json=payload,
                    timeout=aiohttp.ClientTimeout(total=self.timeout)
                ) as response:
                    if 200 <= response.status < 300:
                        return True
            except Exception as e:
                if attempt == self.retry_count - 1:
                    print(f"Webhook alert failed for {url}: {e}")
        
        return False


class AlertService:
    def __init__(self):
        self.channels: List[BaseAlertChannel] = []
        
        if settings.SMTP_ENABLED:
            self.channels.append(SMTPAlertChannel())
        
        if settings.WEBHOOK_ENABLED:
            self.channels.append(WebhookAlertChannel())
    
    async def send_alert(self, alert_type: str, message: str, context: dict = None) -> bool:
        if not self.channels:
            return False
        
        results = await asyncio.gather(
            *[channel.send_alert(alert_type, message, context) for channel in self.channels],
            return_exceptions=True
        )
        
        return any(isinstance(r, bool) and r for r in results)
    
    async def alert_task_failed(self, task: Task, error: str = None):
        if not settings.ALERT_ON_FAILED_TASK:
            return
        
        message = f"Task {task.name} (UUID: {task.uuid}) has failed after {task.retry_count} retries."
        context = {
            "task_uuid": str(task.uuid),
            "task_name": task.name,
            "task_status": task.status.value if hasattr(task.status, 'value') else str(task.status),
            "retry_count": task.retry_count,
            "max_retries": task.max_retries,
            "error": error or task.error_message,
            "user_id": task.user_id
        }
        
        await self.send_alert("TASK_FAILED", message, context)
    
    async def alert_task_success_rate_warning(self, current_rate: float, threshold: float):
        if not settings.ALERT_ON_SUCCESS_RATE_DROP:
            return
        
        message = f"Task success rate dropped below threshold. Current: {current_rate:.2%}, Threshold: {threshold:.2%}"
        context = {
            "current_rate": current_rate,
            "threshold": threshold,
            "timestamp": datetime.utcnow().isoformat()
        }
        
        await self.send_alert("SUCCESS_RATE_WARNING", message, context)
    
    async def alert_system_health(self, healthy: bool, details: dict = None):
        status = "healthy" if healthy else "unhealthy"
        message = f"System health check: {status}"
        context = details or {}
        context["healthy"] = healthy
        
        await self.send_alert("SYSTEM_HEALTH", message, context)


alert_service = AlertService()
