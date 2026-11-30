from uuid import UUID, uuid4

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from app.analytics import classify_balance_results
from app.settings import HISTORICAL_YEAR, RELATIONAL_DATABASE_URL


def create_monthly_balance_job() -> UUID:
    job_id = uuid4()
    outbox_id = uuid4()
    payload = {"job_id": str(job_id), "year": HISTORICAL_YEAR, "months_total": 12}
    with psycopg.connect(RELATIONAL_DATABASE_URL) as connection:
        connection.execute(
            """INSERT INTO ami_analytics_jobs (job_id, implementation, status, months_total)
               VALUES (%s, 'distributed', 'PENDING', 12)""",
            (job_id,),
        )
        connection.execute(
            """INSERT INTO ami_analytics_outbox (outbox_id, job_id, payload)
               VALUES (%s, %s, %s)""",
            (outbox_id, job_id, Jsonb(payload)),
        )
    return job_id


def fail_monthly_balance_job(job_id: UUID, error: Exception) -> None:
    with psycopg.connect(RELATIONAL_DATABASE_URL) as connection:
        connection.execute(
            """UPDATE ami_analytics_jobs
               SET status = 'FAILED', error_message = %s,
                   completed_at = CURRENT_TIMESTAMP
               WHERE job_id = %s AND status IN ('PENDING', 'QUEUED', 'RUNNING')""",
            (str(error)[:2000], job_id),
        )


def get_monthly_balance_job(job_id: UUID) -> dict | None:
    with psycopg.connect(RELATIONAL_DATABASE_URL, row_factory=dict_row) as connection:
        job = connection.execute(
            """SELECT job_id, implementation, status, months_total, months_completed,
                      created_at, started_at, completed_at, elapsed_ms, error_message
               FROM ami_analytics_jobs WHERE job_id = %s""",
            (job_id,),
        ).fetchone()
        if job is None:
            return None
        month_results = connection.execute(
            """SELECT results, rows_returned, reference_rows_compared,
                      reference_rows_matched
               FROM ami_analytics_month_results
               WHERE job_id = %s ORDER BY month_start""",
            (job_id,),
        ).fetchall()

    results = [row for month in month_results for row in month["results"]]
    rows_returned = sum(month["rows_returned"] for month in month_results)
    reference_rows_compared = sum(
        month["reference_rows_compared"] for month in month_results
    )
    reference_rows_matched = sum(
        month["reference_rows_matched"] for month in month_results
    )
    classification = classify_balance_results(results)
    return {
        "job_id": str(job["job_id"]),
        "implementation": job["implementation"],
        "status": job["status"],
        "months_total": job["months_total"],
        "months_completed": job["months_completed"],
        "rows_returned": rows_returned,
        "reference_rows_compared": reference_rows_compared,
        "reference_rows_matched": reference_rows_matched,
        "reference_rows_missing": rows_returned - reference_rows_compared,
        "elapsed_ms": job["elapsed_ms"],
        "created_at": job["created_at"],
        "started_at": job["started_at"],
        "completed_at": job["completed_at"],
        "error_message": job["error_message"],
        **classification,
    }
