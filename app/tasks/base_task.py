from celery import Task

from app.core.celery_app import celery_app


class BaseTask(Task):
    """
    纯配置容器：Celery 任务基类
    仅包含元数据配置，不包含任何业务逻辑
    
    所有横切关注点（监控、通知、数据库更新）
    都通过 Celery 信号机制在 celery_signals.py 中处理
    
    这样做的优势：
    1. 任务函数完全独立，只需关注业务逻辑
    2. 信号处理器在独立线程池中执行，不阻塞 Worker 主线程
    3. 横切关注点与业务逻辑完全解耦
    4. 易于测试和维护
    """
    
    abstract = True
    
    max_retries = celery_app.conf.task_max_retries
    retry_backoff = celery_app.conf.task_retry_backoff
    retry_backoff_max = celery_app.conf.task_retry_backoff_max
    retry_jitter = celery_app.conf.task_retry_jitter


class HighPriorityTask(BaseTask):
    """
    高优先级任务基类
    自动路由到 high_priority 队列
    """
    
    abstract = True
    queue = 'high_priority'


class LowPriorityTask(BaseTask):
    """
    低优先级任务基类
    自动路由到 low_priority 队列
    """
    
    abstract = True
    queue = 'low_priority'


class DefaultPriorityTask(BaseTask):
    """
    默认优先级任务基类
    自动路由到 default 队列
    """
    
    abstract = True
    queue = 'default'
