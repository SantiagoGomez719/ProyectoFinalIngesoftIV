import psycopg

from app.contract import Telemetry
from app.settings import RELATIONAL_DATABASE_URL, TIMESERIES_DATABASE_URL


def persist_telemetry(
    message: Telemetry,
    implementation: str,
    *,
    critical: bool = False,
    severity: str = "INFO",
) -> bool:
    """Persist one message; event_id makes broker redelivery safe to retry."""
    with psycopg.connect(TIMESERIES_DATABASE_URL) as connection:
        cursor = connection.execute(
            """
            INSERT INTO ami_lecturas (
                event_id, meter_id, transformer_id, ts, voltage_rms,
                active_power, cumulative_kwh, event_code, implementation
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            (
                message.event_id,
                message.meter_id,
                message.transformer_id,
                message.timestamp,
                message.voltage_rms,
                message.active_power,
                message.cumulative_kwh,
                message.event_code,
                implementation,
            ),
        )
        inserted = cursor.fetchone() is not None
    if critical:
        # Keep the alert write retryable if telemetry committed but PostgreSQL
        # relational was temporarily unavailable. event_id deduplicates both.
        with psycopg.connect(RELATIONAL_DATABASE_URL) as connection:
            connection.execute(
                """INSERT INTO ami_alertas (
                       event_id, meter_id, transformer_id, ts, event_code, severity
                   ) VALUES (%s, %s, %s, %s, %s, %s)
                   ON CONFLICT (event_id) DO NOTHING""",
                (
                    message.event_id,
                    message.meter_id,
                    message.transformer_id,
                    message.timestamp,
                    message.event_code,
                    severity,
                ),
            )
    return inserted
