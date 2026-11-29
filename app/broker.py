import pika
from concurrent.futures import ThreadPoolExecutor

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


class ConfirmingPublisher:
    """Reuse one confirmed RabbitMQ channel from its owning thread."""

    def __init__(self) -> None:
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="ami-publisher")
        self._connection: pika.BlockingConnection | None = None
        self._channel: pika.adapters.blocking_connection.BlockingChannel | None = None

    def publish(self, message: Telemetry) -> None:
        # Pika connections are thread-affine; all channel work stays on this executor.
        self._executor.submit(self._publish_on_owner_thread, message).result()

    def _publish_on_owner_thread(self, message: Telemetry) -> None:
        try:
            self._ensure_channel()
            confirmed = self._channel.basic_publish(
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
        except Exception:
            self._reset_connection()
            raise

    def _ensure_channel(self) -> None:
        if (
            self._connection is not None
            and self._connection.is_open
            and self._channel is not None
            and self._channel.is_open
        ):
            return

        self._reset_connection()
        self._connection = connect()
        self._channel = self._connection.channel()
        declare_topology(self._channel)
        self._channel.confirm_delivery()

    def _reset_connection(self) -> None:
        connection, self._connection = self._connection, None
        self._channel = None
        if connection is not None and connection.is_open:
            try:
                connection.close()
            except pika.exceptions.AMQPError:
                pass

    def close(self) -> None:
        try:
            self._executor.submit(self._reset_connection).result(timeout=5)
        finally:
            self._executor.shutdown(wait=True)
