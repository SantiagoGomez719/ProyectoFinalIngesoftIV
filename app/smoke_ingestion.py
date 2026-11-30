"""End-to-end check for monolithic and RabbitMQ-backed telemetry ingestion."""

import json
import os
import time
from datetime import datetime
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import UUID, uuid4

import psycopg
from app.settings import RELATIONAL_DATABASE_URL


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


def persisted_rows(event_ids: tuple[UUID, ...]) -> dict[str, str]:
    placeholders = ", ".join(["%s"] * len(event_ids))
    with psycopg.connect(os.environ["TIMESERIES_DATABASE_URL"]) as connection:
        rows = connection.execute(
            f"""SELECT event_id, implementation
                FROM ami_lecturas
                WHERE event_id IN ({placeholders})""",
            event_ids,
        ).fetchall()
    return {str(event_id): implementation for event_id, implementation in rows}


def persisted_alerts(event_ids: tuple[UUID, UUID]) -> dict[str, tuple[str, str]]:
    with psycopg.connect(RELATIONAL_DATABASE_URL) as connection:
        rows = connection.execute(
            """SELECT event_id, event_code, severity
               FROM ami_alertas
               WHERE event_id = %s OR event_id = %s""",
            event_ids,
        ).fetchall()
    return {str(event_id): (event_code, severity) for event_id, event_code, severity in rows}


def main() -> None:
    ids = {
        "monolith_normal": uuid4(),
        "distributed_normal": uuid4(),
        "monolith_critical": uuid4(),
        "distributed_critical": uuid4(),
    }
    payloads = {
        name: {
            "event_id": str(event_id),
            "meter_id": f"SMOKE-{event_id}",
            "transformer_id": f"SMOKE-{event_id}",
            "timestamp": datetime.now().isoformat(timespec="seconds"),
            "voltage_rms": 120.0,
            "active_power": 1.5,
            "cumulative_kwh": 0.25,
            "event_code": "VOLTAGE_SAG" if name.endswith("critical") else "SMOKE_TEST",
        }
        for name, event_id in ids.items()
    }

    monolith_normal = post_twice(MONOLITH_URL, payloads["monolith_normal"])
    monolith_critical = post_twice(MONOLITH_URL, payloads["monolith_critical"])
    distributed_normal = post_twice(DISTRIBUTED_URL, payloads["distributed_normal"])
    distributed_critical = post_twice(DISTRIBUTED_URL, payloads["distributed_critical"])
    for label, responses in (
        ("monolith normal", monolith_normal),
        ("monolith critical", monolith_critical),
    ):
        if [response.get("status") for response in responses] != [
            "persisted", "duplicate_ignored"
        ]:
            raise RuntimeError(f"Respuesta {label} inesperada: {responses}")
    for label, responses in (
        ("distributed normal", distributed_normal),
        ("distributed critical", distributed_critical),
    ):
        if any(response.get("status") != "queued" for response in responses):
            raise RuntimeError(f"Respuesta {label} inesperada: {responses}")

    expected = {
        str(ids["monolith_normal"]): "monolith",
        str(ids["distributed_normal"]): "distributed",
        str(ids["monolith_critical"]): "monolith",
        str(ids["distributed_critical"]): "distributed",
    }
    critical_ids = (ids["monolith_critical"], ids["distributed_critical"])
    expected_alerts = {
        str(critical_ids[0]): ("VOLTAGE_SAG", "CRITICAL"),
        str(critical_ids[1]): ("VOLTAGE_SAG", "CRITICAL"),
    }
    deadline = time.monotonic() + WAIT_SECONDS
    rows = {}
    alerts = {}
    while time.monotonic() < deadline:
        rows = persisted_rows(tuple(ids.values()))
        alerts = persisted_alerts(critical_ids)
        if rows == expected and alerts == expected_alerts:
            break
        time.sleep(1)

    if rows != expected or alerts != expected_alerts:
        raise RuntimeError(
            f"Persistencia incompleta. Lecturas esperadas={expected}; encontradas={rows}; "
            f"alertas esperadas={expected_alerts}; encontradas={alerts}. "
            "Revisa los logs del worker y del API distribuido."
        )

    print(json.dumps({
        "result": "passed",
        "responses": {
            "monolith_normal": monolith_normal,
            "monolith_critical": monolith_critical,
            "distributed_normal": distributed_normal,
            "distributed_critical": distributed_critical,
        },
        "persisted_rows": rows,
        "persisted_alerts": alerts,
        "note": "Quedan cuatro filas SMOKE_TEST/VOLTAGE_SAG y dos alertas; no se borran.",
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
