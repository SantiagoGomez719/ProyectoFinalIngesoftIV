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
EVENT_CATALOG_CACHE_SECONDS = float(os.getenv("EVENT_CATALOG_CACHE_SECONDS", "5"))
HISTORICAL_YEAR = 2025
