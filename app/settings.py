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
