import json
import time
from datetime import date
from uuid import UUID

import pika
import psycopg

from app.broker import connect, declare_topology
from app.analytics_jobs import fail_monthly_balance_job
from app.settings import ANALYTICS_JOB_QUEUE, ANALYTICS_MONTH_QUEUE, HISTORICAL_YEAR, RELATIONAL_DATABASE_URL


def main() -> None:
    while True:
        connection = None
        try:
            connection = connect()
            channel = connection.channel()
            declare_topology(channel)
            channel.confirm_delivery()
            channel.basic_qos(prefetch_count=1)

            def handle_job(ch, method, properties, body: bytes) -> None:
                payload = None
                try:
                    payload = json.loads(body)
                    job_id = UUID(payload["job_id"])
                    year = int(payload["year"])
                    if year != HISTORICAL_YEAR or payload.get("months_total") != 12:
                        raise ValueError("Trabajo anual no compatible con el dataset configurado")

                    with psycopg.connect(RELATIONAL_DATABASE_URL) as database:
                        job = database.execute(
                            "SELECT status FROM ami_analytics_jobs WHERE job_id = %s",
                            (job_id,),
                        ).fetchone()
                    if job is None or job[0] in ("COMPLETED", "FAILED"):
                        ch.basic_ack(delivery_tag=method.delivery_tag)
                        return

                    with psycopg.connect(RELATIONAL_DATABASE_URL) as database:
                        database.execute(
                            """UPDATE ami_analytics_jobs
                               SET status = 'RUNNING',
                                   started_at = COALESCE(started_at, CURRENT_TIMESTAMP)
                               WHERE job_id = %s AND status IN ('PENDING', 'QUEUED', 'RUNNING')""",
                            (job_id,),
                        )

                    for month in range(1, 13):
                        month_start = date(year, month, 1)
                        task = {
                            "job_id": str(job_id),
                            "month_start": month_start.isoformat(),
                        }
                        confirmed = ch.basic_publish(
                            exchange="",
                            routing_key=ANALYTICS_MONTH_QUEUE,
                            body=json.dumps(task).encode("utf-8"),
                            properties=pika.BasicProperties(
                                content_type="application/json",
                                delivery_mode=pika.DeliveryMode.Persistent,
                                message_id=f"{job_id}:{month_start.isoformat()}",
                            ),
                            mandatory=True,
                        )
                        if not confirmed:
                            raise RuntimeError("RabbitMQ no confirmó una tarea mensual")
                except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
                    if isinstance(payload, dict) and payload.get("job_id"):
                        try:
                            fail_monthly_balance_job(UUID(payload["job_id"]), exc)
                        except (ValueError, psycopg.Error):
                            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                            return
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                except Exception:
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                else:
                    ch.basic_ack(delivery_tag=method.delivery_tag)

            channel.basic_consume(queue=ANALYTICS_JOB_QUEUE, on_message_callback=handle_job)
            channel.start_consuming()
        except (pika.exceptions.AMQPError, OSError):
            time.sleep(3)
        finally:
            if connection is not None and connection.is_open:
                connection.close()


if __name__ == "__main__":
    main()
