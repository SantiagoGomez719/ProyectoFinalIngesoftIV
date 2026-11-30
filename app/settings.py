import os


TIMESERIES_DATABASE_URL = os.getenv(
    "TIMESERIES_DATABASE_URL",
    os.getenv("DATABASE_URL", "postgresql://ami_user:ami_local_change_me@localhost:55432/amidb"),
)
RELATIONAL_DATABASE_URL = os.getenv(
    "RELATIONAL_DATABASE_URL",
    "postgresql://ami_user:ami_local_change_me@localhost:55433/ami_core",
)
RABBITMQ_URL = os.getenv(
    "RABBITMQ_URL", "amqp://ami_user:ami_local_change_me@localhost:5672/%2F"
)
QUEUE_NAME = "ami.telemetry"
DEAD_EXCHANGE = "ami.dead"
DEAD_QUEUE = "ami.telemetry.dead"
CRITICAL_QUEUE_NAME = "ami.telemetry.critical"
CRITICAL_DEAD_QUEUE = "ami.telemetry.critical.dead"
ANALYTICS_JOB_QUEUE = "ami.analytics.jobs"
ANALYTICS_JOB_DEAD_QUEUE = "ami.analytics.jobs.dead"
ANALYTICS_MONTH_QUEUE = "ami.analytics.months"
ANALYTICS_MONTH_DEAD_QUEUE = "ami.analytics.months.dead"
STATE_CHANGE_EXCHANGE = "ami.state.changes"
STATE_CHANGE_QUEUE = "ami.state.monitoring"
STATE_CHANGE_DEAD_QUEUE = "ami.state.monitoring.dead"
EVENT_CATALOG_CACHE_SECONDS = float(os.getenv("EVENT_CATALOG_CACHE_SECONDS", "5"))
HISTORICAL_YEAR = 2025
JWT_SECRET = os.getenv("JWT_SECRET", "")
INTERNAL_SERVICE_TOKEN = os.getenv("INTERNAL_SERVICE_TOKEN", "")
ACCESS_TOKEN_TTL_SECONDS = int(os.getenv("ACCESS_TOKEN_TTL_SECONDS", "3600"))
API_RATE_LIMIT_PER_MINUTE = int(os.getenv("API_RATE_LIMIT_PER_MINUTE", "200"))
ADMIN_SECURITY_URL = os.getenv("ADMIN_SECURITY_URL", "http://ami_admin_security:8002")
DISTRIBUTED_API_URL = os.getenv("DISTRIBUTED_API_URL", "http://ami_distributed_api:8001")
MONITORING_URL = os.getenv("MONITORING_URL", "http://ami_monitoring:8004")
MONITORING_WS_URL = os.getenv("MONITORING_WS_URL", "ws://ami_monitoring:8004/monitoring/ws")
CRITICAL_LOSS_PERCENT = float(os.getenv("CRITICAL_LOSS_PERCENT", "10"))
CRITICAL_PERSISTENCE_MONTHS = int(os.getenv("CRITICAL_PERSISTENCE_MONTHS", "3"))
