import time

import psycopg
from psycopg.rows import dict_row

from app.broker import publish_json
from app.settings import ANALYTICS_JOB_QUEUE, RELATIONAL_DATABASE_URL


def dispatch_one() -> str:
    """Publish one outbox item; a crash after publish safely causes an idempotent replay."""
    with psycopg.connect(RELATIONAL_DATABASE_URL, row_factory=dict_row) as connection:
        with connection.transaction():
            item = connection.execute(
                """SELECT outbox_id, job_id, payload
                   FROM ami_analytics_outbox
                   WHERE published_at IS NULL
                   ORDER BY created_at
                   FOR UPDATE SKIP LOCKED
                   LIMIT 1"""
            ).fetchone()
            if item is None:
                return "empty"

            try:
                publish_json(ANALYTICS_JOB_QUEUE, item["payload"], str(item["outbox_id"]))
            except Exception as exc:
                connection.execute(
                    """UPDATE ami_analytics_outbox
                       SET attempts = attempts + 1, last_error = %s
                       WHERE outbox_id = %s""",
                    (str(exc)[:2000], item["outbox_id"]),
                )
                return "retry"

            connection.execute(
                """UPDATE ami_analytics_outbox
                   SET attempts = attempts + 1, published_at = CURRENT_TIMESTAMP,
                       last_error = NULL
                   WHERE outbox_id = %s""",
                (item["outbox_id"],),
            )
    return "published"


def main() -> None:
    while True:
        try:
            outcome = dispatch_one()
        except psycopg.Error:
            time.sleep(3)
            continue

        if outcome == "empty":
            time.sleep(1)
        elif outcome == "retry":
            time.sleep(3)


if __name__ == "__main__":
    main()
