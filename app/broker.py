import pika

from app.contract import Telemetry
from app.settings import DEAD_EXCHANGE, DEAD_QUEUE, QUEUE_NAME, RABBITMQ_URL


def connect() -> pika.BlockingConnection:
    parameters = pika.URLParameters(RABBITMQ_URL)
    parameters.heartbeat = 30
    parameters.blocked_connection_timeout = 30
    return pika.BlockingConnection(parameters)


def declare_topology(channel: pika.adapters.blocking_connection.BlockingChannel) -> None:
    channel.exchange_declare(exchange=DEAD_EXCHANGE, exchange_type="direct", durable=True)
    channel.queue_declare(queue=DEAD_QUEUE, durable=True)
    channel.queue_bind(queue=DEAD_QUEUE, exchange=DEAD_EXCHANGE, routing_key=QUEUE_NAME)
    channel.queue_declare(
        queue=QUEUE_NAME,
        durable=True,
        arguments={
            "x-dead-letter-exchange": DEAD_EXCHANGE,
            "x-dead-letter-routing-key": QUEUE_NAME,
        },
    )


def publish(message: Telemetry) -> None:
    connection = connect()
    try:
        channel = connection.channel()
        declare_topology(channel)
        channel.confirm_delivery()
        confirmed = channel.basic_publish(
            exchange="",
            routing_key=QUEUE_NAME,
            body=message.model_dump_json().encode("utf-8"),
            properties=pika.BasicProperties(
                content_type="application/json",
                delivery_mode=pika.DeliveryMode.Persistent,
                message_id=str(message.event_id),
            ),
            mandatory=True,
        )
        if not confirmed:
            raise RuntimeError("RabbitMQ no confirmó la publicación")
    finally:
        if connection.is_open:
            connection.close()
