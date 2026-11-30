"""End-to-end check for monolithic and RabbitMQ-backed telemetry ingestion."""

import json
import os
import time
from datetime import datetime
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import UUID, uuid4

import psycopg


MONOLITH_URL = os.getenv("SMOKE_MONOLITH_URL", "http://ami_monolith:8000/telemetry")
DISTRIBUTED_URL = os.getenv(
    "SMOKE_DISTRIBUTED_URL", "http://ami_distributed_api:8001/telemetry"
)
WAIT_SECONDS = int(os.getenv("SMOKE_WAIT_SECONDS", "45"))


def post_twice(url: str, payload: dict) -> list[dict]:
    responses = []
    for _ in range(2):
        request = Request(
            url,
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urlopen(request, timeout=10) as response:
                responses.append(json.loads(response.read()))
        except (HTTPError, URLError, TimeoutError) as exc:
            detail = exc.read().decode("utf-8", errors="replace") if isinstance(exc, HTTPError) else str(exc)
            raise RuntimeError(f"POST a {url} falló: {detail}") from exc
    return responses


def persisted_rows(event_ids: tuple[UUID, UUID]) -> dict[str, str]:
    with psycopg.connect(os.environ["TIMESERIES_DATABASE_URL"]) as connection:
        rows = connection.execute(
            """SELECT event_id, implementation
               FROM ami_lecturas
               WHERE event_id = %s OR event_id = %s""",
            event_ids,
        ).fetchall()
    return {str(event_id): implementation for event_id, implementation in rows}


def main() -> None:
    monolith_id, distributed_id = uuid4(), uuid4()
    payloads = (
        {
            "event_id": str(monolith_id),
            "meter_id": f"SMOKE-{monolith_id}",
            "transformer_id": f"SMOKE-{monolith_id}",
            "timestamp": datetime.now().isoformat(timespec="seconds"),
            "voltage_rms": 120.0,
            "active_power": 1.5,
            "cumulative_kwh": 0.25,
            "event_code": "SMOKE_TEST",
        },
        {
            "event_id": str(distributed_id),
            "meter_id": f"SMOKE-{distributed_id}",
            "transformer_id": f"SMOKE-{distributed_id}",
            "timestamp": datetime.now().isoformat(timespec="seconds"),
            "voltage_rms": 120.0,
            "active_power": 1.5,
            "cumulative_kwh": 0.25,
            "event_code": "SMOKE_TEST",
        },
    )

    monolith_responses = post_twice(MONOLITH_URL, payloads[0])
    distributed_responses = post_twice(DISTRIBUTED_URL, payloads[1])
    if [response.get("status") for response in monolith_responses] != [
        "persisted", "duplicate_ignored"
    ]:
        raise RuntimeError(f"Respuesta monolítica inesperada: {monolith_responses}")
    if any(response.get("status") != "queued" for response in distributed_responses):
        raise RuntimeError(f"Respuesta distribuida inesperada: {distributed_responses}")

    expected = {
        str(monolith_id): "monolith",
        str(distributed_id): "distributed",
    }
    deadline = time.monotonic() + WAIT_SECONDS
    rows = {}
    while time.monotonic() < deadline:
        rows = persisted_rows((monolith_id, distributed_id))
        if rows == expected:
            break
        time.sleep(1)

    if rows != expected:
        raise RuntimeError(
            f"Persistencia incompleta. Esperado={expected}; encontrado={rows}. "
            "Revisa los logs del worker y del API distribuido."
        )

    print(json.dumps({
        "result": "passed",
        "monolith_responses": monolith_responses,
        "distributed_responses": distributed_responses,
        "persisted_rows": rows,
        "note": "Las dos filas SMOKE_TEST quedan en ami_lecturas; no se borran.",
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
