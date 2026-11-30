"""End-to-end check for durable critical-state notification and deduplication."""

import asyncio
import json
import os
from datetime import datetime
from uuid import uuid4

import httpx
import psycopg
from websockets.asyncio.client import connect

from app.settings import (
    INTERNAL_SERVICE_TOKEN,
    RELATIONAL_DATABASE_URL,
)


DISTRIBUTED_URL = os.getenv(
    "SMOKE_DISTRIBUTED_URL", "http://ami_distributed_api:8001/telemetry"
)
ALERT_URL = os.getenv(
    "SMOKE_ALERT_URL", "http://ami_distributed_api:8001/alerts"
)
MONITORING_WS_URL = os.getenv(
    "SMOKE_MONITORING_WS_URL", "ws://127.0.0.1:8004/monitoring/ws"
)
WAIT_SECONDS = int(os.getenv("SMOKE_WAIT_SECONDS", "45"))


def sample_meter() -> tuple[str, str, str | None]:
    with psycopg.connect(RELATIONAL_DATABASE_URL) as connection:
        row = connection.execute(
            """SELECT m.meter_id, t.transformer_id, c.zona
               FROM medidores m
               JOIN transformadores t USING (transformer_id)
               JOIN circuitos c USING (circuit_id)
               ORDER BY m.meter_id
               LIMIT 1"""
        ).fetchone()
    if row is None:
        raise RuntimeError("No hay medidores asociados para ejecutar el smoke test")
    return row


def persisted_state(event_id) -> tuple[int, int]:
    with psycopg.connect(RELATIONAL_DATABASE_URL) as connection:
        state_event_count = connection.execute(
            "SELECT COUNT(*) FROM ami_estado_eventos WHERE event_id = %s",
            (event_id,),
        ).fetchone()[0]
        current_state_count = connection.execute(
            "SELECT COUNT(*) FROM ami_estado_actual WHERE last_event_id = %s",
            (event_id,),
        ).fetchone()[0]
    return state_event_count, current_state_count


async def main() -> None:
    if len(INTERNAL_SERVICE_TOKEN) < 32:
        raise RuntimeError("INTERNAL_SERVICE_TOKEN debe tener al menos 32 caracteres")

    meter_id, transformer_id, zone = sample_meter()
    event_id = uuid4()
    payload = {
        "event_id": str(event_id),
        "meter_id": meter_id,
        "transformer_id": transformer_id,
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "voltage_rms": 90.0,
        "active_power": 1.5,
        "cumulative_kwh": 125.25,
        "event_code": "VOLTAGE_SAG",
    }

    async with connect(
        MONITORING_WS_URL,
        additional_headers={"X-Internal-Service-Token": INTERNAL_SERVICE_TOKEN},
        open_timeout=10,
    ) as socket:
        await socket.send(json.dumps({"username": "observer-smoke", "role": "admin", "zones": []}))
        snapshot = json.loads(await asyncio.wait_for(socket.recv(), timeout=10))
        if snapshot.get("type") != "snapshot":
            raise RuntimeError(f"El gateway no envió su snapshot inicial: {snapshot}")

        async with httpx.AsyncClient(timeout=15) as client:
            response = await client.post(DISTRIBUTED_URL, json=payload)
        if response.status_code != 202:
            raise RuntimeError(f"La API distribuida respondió {response.status_code}: {response.text}")

        deadline = asyncio.get_running_loop().time() + WAIT_SECONDS
        delivered = None
        while asyncio.get_running_loop().time() < deadline:
            remaining = deadline - asyncio.get_running_loop().time()
            try:
                message = json.loads(await asyncio.wait_for(socket.recv(), timeout=remaining))
            except TimeoutError:
                break
            if message.get("type") == "state_change" and message.get("event", {}).get("event_id") == str(event_id):
                delivered = message["event"]
                break
        if delivered is None:
            raise RuntimeError(f"No llegó el evento {event_id} por WebSocket en {WAIT_SECONDS}s")
        if delivered.get("zona") != zone or delivered.get("transformer_id") != transformer_id:
            raise RuntimeError("El evento recibido no conserva el transformador y zona esperados")

    deadline = asyncio.get_running_loop().time() + WAIT_SECONDS
    counts = (0, 0)
    while asyncio.get_running_loop().time() < deadline:
        counts = await asyncio.to_thread(persisted_state, event_id)
        if counts == (1, 1):
            break
        await asyncio.sleep(1)
    if counts != (1, 1):
        raise RuntimeError(f"El estado crítico no quedó persistido una sola vez: {counts}")

    headers = {
        "X-Internal-Service-Token": INTERNAL_SERVICE_TOKEN,
        "X-AMI-Actor": "observer-smoke",
        "X-AMI-Role": "admin",
        "X-AMI-Zones": "[]",
    }
    async with httpx.AsyncClient(timeout=15) as client:
        acknowledged = await client.patch(
            f"{ALERT_URL}/{event_id}",
            json={"status": "ACKNOWLEDGED"},
            headers=headers,
        )
        if acknowledged.status_code != 200:
            raise RuntimeError(
                f"No se pudo reconocer la alerta: {acknowledged.status_code} {acknowledged.text}"
            )
        closed = await client.patch(
            f"{ALERT_URL}/{event_id}",
            json={"status": "CLOSED"},
            headers=headers,
        )
        if closed.status_code != 200:
            raise RuntimeError(
                f"No se pudo cerrar la alerta: {closed.status_code} {closed.text}"
            )
        lifecycle = closed.json()
        if lifecycle.get("status") != "CLOSED" or not lifecycle.get("acknowledged_at") or not lifecycle.get("closed_at"):
            raise RuntimeError(f"La transición no dejó auditoría completa: {lifecycle}")

    print(json.dumps({
        "result": "passed",
        "event_id": str(event_id),
        "transformer_id": transformer_id,
        "zone": zone,
        "websocket_delivery": "received",
        "state_event_rows": counts[0],
        "current_state_rows": counts[1],
        "alert_lifecycle": lifecycle,
        "note": "Deja una lectura, una alerta cerrada con auditoría y un evento de estado; no los elimina.",
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
