"""Copia alertas legadas a PostgreSQL relacional sin borrar el origen."""

import json

import psycopg

from app.settings import RELATIONAL_DATABASE_URL, TIMESERIES_DATABASE_URL


BATCH_SIZE = 1000
BASE_COLUMNS = (
    "event_id",
    "meter_id",
    "transformer_id",
    "ts",
    "event_code",
    "severity",
    "status",
    "created_at",
)
AUDIT_COLUMNS = (
    "acknowledged_by",
    "acknowledged_at",
    "closed_by",
    "closed_at",
)
TARGET_COLUMNS = (*BASE_COLUMNS, *AUDIT_COLUMNS)


def copy_alerts() -> dict[str, int]:
    rows_scanned = 0
    with psycopg.connect(TIMESERIES_DATABASE_URL) as source:
        exists = source.execute("SELECT to_regclass('public.ami_alertas')").fetchone()[0]
        if exists is None:
            return {"rows_scanned": 0}
        columns = {
            row[0]
            for row in source.execute(
                """SELECT column_name FROM information_schema.columns
                   WHERE table_schema = 'public' AND table_name = 'ami_alertas'"""
            ).fetchall()
        }
        selected = [
            column if column in columns else f"NULL AS {column}"
            for column in TARGET_COLUMNS
        ]
        source_cursor = source.cursor(name="ami_alert_migration")
        source_cursor.execute(f"SELECT {', '.join(selected)} FROM ami_alertas ORDER BY event_id")

        placeholders = ", ".join(["%s"] * len(TARGET_COLUMNS))
        target_sql = (
            f"INSERT INTO ami_alertas ({', '.join(TARGET_COLUMNS)}) "
            f"VALUES ({placeholders}) ON CONFLICT (event_id) DO NOTHING"
        )
        with psycopg.connect(RELATIONAL_DATABASE_URL) as target:
            target_cursor = target.cursor()
            while batch := source_cursor.fetchmany(BATCH_SIZE):
                target_cursor.executemany(target_sql, batch)
                rows_scanned += len(batch)

    return {"rows_scanned": rows_scanned}


def main() -> None:
    print(json.dumps(copy_alerts(), ensure_ascii=False))


if __name__ == "__main__":
    main()
