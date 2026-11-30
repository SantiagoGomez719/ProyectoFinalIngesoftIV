from datetime import datetime
from uuid import UUID

import psycopg
from psycopg.rows import dict_row

from app.settings import RELATIONAL_DATABASE_URL


def state_change_payload(message, severity: str) -> dict:
    return {
        **message.model_dump(mode="json"),
        "severity": severity,
    }


def apply_critical_state_change(event: dict) -> dict | None:
    """Idempotently persist a critical event and return its zone-enriched update."""
    event_id = UUID(str(event["event_id"]))
    event_timestamp = event["timestamp"]
    if isinstance(event_timestamp, str):
        event_timestamp = datetime.fromisoformat(event_timestamp)
    with psycopg.connect(RELATIONAL_DATABASE_URL, row_factory=dict_row) as connection:
        inserted = connection.execute(
            """INSERT INTO ami_estado_eventos (
                   event_id, transformer_id, meter_id, ts, event_code, severity,
                   voltage_rms, active_power, cumulative_kwh
               ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (event_id) DO NOTHING
               RETURNING event_id""",
            (
                event_id,
                event["transformer_id"],
                event["meter_id"],
                event_timestamp,
                event["event_code"],
                event["severity"],
                event.get("voltage_rms"),
                event.get("active_power"),
                event.get("cumulative_kwh"),
            ),
        ).fetchone()
        if inserted is None:
            return None

        metadata = connection.execute(
            """SELECT t.circuit_id, c.zona
               FROM transformadores t
               JOIN circuitos c USING (circuit_id)
               WHERE t.transformer_id = %s""",
            (event["transformer_id"],),
        ).fetchone()
        if metadata is None:
            return None

        current = connection.execute(
            """INSERT INTO ami_estado_actual (
                   transformer_id, circuit_id, last_event_id, meter_id, ts,
                   voltage_rms, active_power, cumulative_kwh, event_code, severity
               ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (transformer_id) DO UPDATE SET
                   circuit_id = EXCLUDED.circuit_id,
                   last_event_id = EXCLUDED.last_event_id,
                   meter_id = EXCLUDED.meter_id,
                   ts = EXCLUDED.ts,
                   voltage_rms = EXCLUDED.voltage_rms,
                   active_power = EXCLUDED.active_power,
                   cumulative_kwh = EXCLUDED.cumulative_kwh,
                   event_code = EXCLUDED.event_code,
                   severity = EXCLUDED.severity,
                   updated_at = CURRENT_TIMESTAMP
               WHERE EXCLUDED.ts >= ami_estado_actual.ts
               RETURNING transformer_id""",
            (
                event["transformer_id"],
                metadata["circuit_id"],
                event_id,
                event["meter_id"],
                event_timestamp,
                event.get("voltage_rms"),
                event.get("active_power"),
                event.get("cumulative_kwh"),
                event["event_code"],
                event["severity"],
            ),
        ).fetchone()
        if current is None:
            return None

    return {
        "event_id": str(event_id),
        "meter_id": event["meter_id"],
        "transformer_id": event["transformer_id"],
        "circuit_id": metadata["circuit_id"],
        "zona": metadata["zona"],
        "timestamp": event_timestamp.isoformat(),
        "event_code": event["event_code"],
        "severity": event["severity"],
        "voltage_rms": event.get("voltage_rms"),
        "active_power": event.get("active_power"),
        "cumulative_kwh": event.get("cumulative_kwh"),
    }
