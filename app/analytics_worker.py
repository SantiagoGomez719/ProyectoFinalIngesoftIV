import json
import time
from datetime import date
from uuid import UUID

import pika
import psycopg
from fastapi.encoders import jsonable_encoder
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from app.analytics import calculate_month_balance
from app.analytics_jobs import fail_monthly_balance_job
from app.broker import connect, declare_topology
from app.settings import ANALYTICS_MONTH_QUEUE, RELATIONAL_DATABASE_URL


def persist_month_result(job_id: UUID, month_start: date, result: dict) -> bool:
    with psycopg.connect(RELATIONAL_DATABASE_URL) as connection:
        job = connection.execute(
            "SELECT status FROM ami_analytics_jobs WHERE job_id = %s FOR UPDATE",
            (job_id,),
        ).fetchone()
        if job is None or job[0] in ("COMPLETED", "FAILED"):
            return False

        inserted = connection.execute(
            """INSERT INTO ami_analytics_month_results (
                   job_id, month_start, results, rows_returned,
                   reference_rows_compared, reference_rows_matched, elapsed_ms
               ) VALUES (%s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (job_id, month_start) DO NOTHING
               RETURNING month_start""",
            (
                job_id,
                month_start,
                Jsonb(jsonable_encoder(result["results"])),
                result["rows_returned"],
                result["reference_rows_compared"],
                result["reference_rows_matched"],
                result["elapsed_ms"],
            ),
        ).fetchone()
        if inserted is None:
            return False

        connection.execute(
            """UPDATE ami_analytics_jobs
               SET status = CASE
                       WHEN months_completed + 1 >= months_total THEN 'COMPLETED'
                       ELSE 'RUNNING'
                   END,
                   months_completed = months_completed + 1,
                   completed_at = CASE
                       WHEN months_completed + 1 >= months_total THEN CURRENT_TIMESTAMP
                       ELSE completed_at
                   END,
                   elapsed_ms = CASE
                       WHEN months_completed + 1 >= months_total
                       THEN (EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - COALESCE(started_at, CURRENT_TIMESTAMP))) * 1000)::bigint
                       ELSE elapsed_ms
                   END
               WHERE job_id = %s AND status IN ('PENDING', 'QUEUED', 'RUNNING')""",
            (job_id,),
        )
        return True


def month_task_needs_processing(job_id: UUID, month_start: date) -> bool:
    with psycopg.connect(RELATIONAL_DATABASE_URL) as connection:
        task = connection.execute(
            """SELECT job.status,
                      EXISTS (
                          SELECT 1
                          FROM ami_analytics_month_results AS result
                          WHERE result.job_id = job.job_id
                            AND result.month_start = %s
                      ) AS month_already_saved
               FROM ami_analytics_jobs AS job
               WHERE job.job_id = %s""",
            (month_start, job_id),
        ).fetchone()

    return bool(
        task
        and task[0] in ("PENDING", "QUEUED", "RUNNING")
        and not task[1]
    )


def process_month_task(payload: dict) -> None:
    job_id = UUID(payload["job_id"])
    month_start = date.fromisoformat(payload["month_start"])
    if not month_task_needs_processing(job_id, month_start):
        return

    result = calculate_month_balance(month_start)
    persist_month_result(job_id, month_start, result)


def main() -> None:
    while True:
        connection = None
        try:
            connection = connect()
            channel = connection.channel()
            declare_topology(channel)
            channel.basic_qos(prefetch_count=1)

            def handle_task(ch, method, properties, body: bytes) -> None:
                payload = None
                try:
                    payload = json.loads(body)
                    process_month_task(payload)
                except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
                    if isinstance(payload, dict) and payload.get("job_id"):
                        try:
                            fail_monthly_balance_job(UUID(payload["job_id"]), exc)
                        except psycopg.Error:
                            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                            return
                        except ValueError:
                            pass
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                except psycopg.Error:
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                except Exception as exc:
                    if isinstance(payload, dict) and payload.get("job_id"):
                        try:
                            fail_monthly_balance_job(UUID(payload["job_id"]), exc)
                        except psycopg.Error:
                            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                            return
                        except ValueError:
                            pass
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                else:
                    ch.basic_ack(delivery_tag=method.delivery_tag)

            channel.basic_consume(queue=ANALYTICS_MONTH_QUEUE, on_message_callback=handle_task)
            channel.start_consuming()
        except (pika.exceptions.AMQPError, OSError):
            time.sleep(3)
        finally:
            if connection is not None and connection.is_open:
                connection.close()


if __name__ == "__main__":
    main()
