import json
import time

import pika
from pydantic import ValidationError

from app.broker import connect, declare_topology, publish_state_change
from app.contract import Telemetry
from app.settings import CRITICAL_QUEUE_NAME, QUEUE_NAME
from app.store import persist_telemetry
from app.state import state_change_payload


def main() -> None:
    while True:
        connection = None
        try:
            connection = connect()
            channel = connection.channel()
            declare_topology(channel)
            channel.confirm_delivery()
            channel.basic_qos(prefetch_count=100)

            def handle_message(ch: pika.adapters.blocking_connection.BlockingChannel,
                               method: pika.spec.Basic.Deliver,
                               properties: pika.spec.BasicProperties,
                               body: bytes) -> None:
                try:
                    message = Telemetry.model_validate(json.loads(body))
                    headers = properties.headers or {}
                    critical = method.routing_key == CRITICAL_QUEUE_NAME
                    severity = headers.get("severity", "CRITICAL" if critical else "INFO")
                    persist_telemetry(
                        message,
                        "distributed",
                        critical=critical,
                        severity=severity,
                    )
                    if critical:
                        publish_state_change(
                            ch,
                            state_change_payload(message, severity),
                            str(message.event_id),
                        )
                except (ValidationError, ValueError, json.JSONDecodeError):
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                except Exception:
                    # A database failure must not be acknowledged as successful.
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                else:
                    ch.basic_ack(delivery_tag=method.delivery_tag)

            channel.basic_consume(queue=QUEUE_NAME, on_message_callback=handle_message)
            channel.basic_consume(queue=CRITICAL_QUEUE_NAME, on_message_callback=handle_message)
            channel.start_consuming()
        except (pika.exceptions.AMQPError, OSError):
            time.sleep(3)
        finally:
            if connection is not None and connection.is_open:
                connection.close()


if __name__ == "__main__":
    main()
