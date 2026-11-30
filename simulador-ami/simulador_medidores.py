from __future__ import annotations

import argparse
import asyncio
import json
import math
import random
import statistics
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path
from time import monotonic, perf_counter
from uuid import UUID, uuid4

import httpx
import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.settings import RELATIONAL_DATABASE_URL, TIMESERIES_DATABASE_URL


EVENT_CODES = ("VOLTAGE_SAG", "OVERLOAD", "LAST_GASP", "TAMPER", "FRAUD")
FIELD_EVENT_CODES = ("LAST_GASP", "TAMPER", "FRAUD", "OVERLOAD")


def load_devices(device_type: str) -> list[tuple[str, str, bool]]:
    queries = {
        "all": """
            SELECT meter_id, transformer_id, FALSE AS is_macro FROM medidores
            UNION ALL
            SELECT macromedidor_id AS meter_id, transformer_id, TRUE AS is_macro
            FROM transformadores
            ORDER BY 2, 1
        """,
        "smart": """
            SELECT meter_id, transformer_id, FALSE AS is_macro
            FROM medidores ORDER BY transformer_id, meter_id
        """,
        "macro": """
            SELECT macromedidor_id AS meter_id, transformer_id, TRUE AS is_macro
            FROM transformadores ORDER BY transformer_id, macromedidor_id
        """,
        "terminal": """
            SELECT meter_id, transformer_id, FALSE AS is_macro
            FROM medidores ORDER BY transformer_id, meter_id
        """,
    }
    with psycopg.connect(RELATIONAL_DATABASE_URL) as connection:
        return list(connection.execute(queries[device_type]).fetchall())


def make_payload(
    device: tuple[str, str, bool],
    cumulative_kwh: dict[str, float],
    rng: random.Random,
    event_rate: float,
    *,
    field_terminal: bool = False,
) -> dict:
    meter_id, transformer_id, is_macro = device
    event_code = (
        rng.choice(FIELD_EVENT_CODES)
        if field_terminal
        else rng.choice(EVENT_CODES) if rng.random() < event_rate else "NORMAL"
    )

    if event_code == "VOLTAGE_SAG":
        voltage = round(rng.uniform(75.0, 105.0), 1)
    else:
        voltage = round(rng.uniform(117.0, 123.0), 1)

    if event_code == "LAST_GASP":
        active_power = 0.0
    elif event_code == "OVERLOAD":
        active_power = round(rng.uniform(25.0, 40.0) if is_macro else rng.uniform(6.0, 10.0), 3)
    elif event_code == "FRAUD":
        active_power = round(rng.uniform(0.01, 0.08), 3)
    else:
        active_power = round(rng.uniform(5.0, 20.0) if is_macro else rng.uniform(0.05, 4.0), 3)

    current_energy = cumulative_kwh.setdefault(meter_id, rng.uniform(100.0, 50000.0))
    current_energy += active_power / 120.0  # 30-second interval expressed in kWh.
    cumulative_kwh[meter_id] = current_energy

    return {
        "event_id": str(uuid4()),
        "meter_id": meter_id,
        "transformer_id": transformer_id,
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "voltage_rms": voltage,
        "active_power": active_power,
        "cumulative_kwh": round(current_energy, 3),
        "event_code": event_code,
    }


def read_persisted_events(event_ids: list[UUID]) -> dict[str, int]:
    if not event_ids:
        return {}
    with psycopg.connect(TIMESERIES_DATABASE_URL) as connection:
        rows = connection.execute(
            """SELECT event_id, COUNT(*)
               FROM ami_lecturas
               WHERE event_id = ANY(%s)
               GROUP BY event_id""",
            (event_ids,),
        ).fetchall()
    return {str(event_id): count for event_id, count in rows}


async def run(args: argparse.Namespace) -> dict:
    devices = load_devices(args.device_type)
    if not devices:
        raise RuntimeError("No hay dispositivos en medidores/transformadores; carga primero los catálogos CSV")

    rng = random.Random(args.seed)
    energy_by_meter: dict[str, float] = {}
    queue: asyncio.Queue = asyncio.Queue(maxsize=args.concurrency * 2)
    latencies_ms: list[float] = []
    statuses: Counter[str] = Counter()
    event_counts: Counter[str] = Counter()
    success_count = 0
    event_ids: list[UUID] = []

    limits = httpx.Limits(
        max_connections=args.concurrency,
        max_keepalive_connections=args.concurrency,
    )
    timeout = httpx.Timeout(args.timeout_seconds)

    async with httpx.AsyncClient(limits=limits, timeout=timeout) as client:
        async def sender() -> None:
            nonlocal success_count
            while True:
                item = await queue.get()
                if item is None:
                    queue.task_done()
                    return

                started = perf_counter()
                try:
                    response = await client.post(args.url, json=item)
                    statuses[str(response.status_code)] += 1
                    if 200 <= response.status_code < 300:
                        success_count += 1
                except httpx.HTTPError:
                    statuses["error"] += 1
                finally:
                    latencies_ms.append((perf_counter() - started) * 1000)
                    queue.task_done()

        workers = [asyncio.create_task(sender()) for _ in range(args.concurrency)]
        started_at = perf_counter()

        for sequence in range(args.messages):
            if args.rate > 0:
                due_at = started_at + sequence / args.rate
                delay = due_at - perf_counter()
                if delay > 0:
                    await asyncio.sleep(delay)

            device = devices[sequence % len(devices)]
            payload = make_payload(
                device,
                energy_by_meter,
                rng,
                args.event_rate,
                field_terminal=args.device_type == "terminal",
            )
            event_ids.append(UUID(payload["event_id"]))
            event_counts[payload["event_code"]] += 1
            await queue.put(payload)

        await queue.join()
        elapsed_seconds = perf_counter() - started_at
        for _ in workers:
            await queue.put(None)
        await asyncio.gather(*workers)

    persistence_started = monotonic()
    persistence_deadline = persistence_started + args.persistence_wait_seconds
    persisted = await asyncio.to_thread(read_persisted_events, event_ids)
    while len(persisted) < len(event_ids) and monotonic() < persistence_deadline:
        await asyncio.sleep(1)
        persisted = await asyncio.to_thread(read_persisted_events, event_ids)
    persistence_wait_seconds = monotonic() - persistence_started

    ordered = sorted(latencies_ms)
    p95_index = max(0, math.ceil(0.95 * len(ordered)) - 1)
    return {
        "target": args.url,
        "device_type": args.device_type,
        "devices_available": len(devices),
        "messages_attempted": args.messages,
        "messages_succeeded": success_count,
        "messages_failed": args.messages - success_count,
        "messages_persisted": len(persisted),
        "messages_missing_in_database": len(event_ids) - len(persisted),
        "database_persistence_rate_pct": round(100 * len(persisted) / args.messages, 3),
        "persistence_wait_seconds": round(persistence_wait_seconds, 3),
        "success_rate_pct": round(100 * success_count / args.messages, 3),
        "missing_rate_pct": round(100 * (args.messages - success_count) / args.messages, 3),
        "event_rate_requested": args.event_rate,
        "event_counts": dict(event_counts),
        "duration_seconds": round(elapsed_seconds, 3),
        "throughput_success_per_second": round(success_count / elapsed_seconds, 2),
        "latency_mean_ms": round(statistics.fmean(ordered), 2) if ordered else 0,
        "latency_p95_ms": round(ordered[p95_index], 2) if ordered else 0,
        "http_statuses": dict(statuses),
        "seed": args.seed,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Genera carga AMI concurrente contra una API")
    parser.add_argument("--url", required=True, help="URL completa de POST /telemetry")
    parser.add_argument("--messages", type=int, default=1000)
    parser.add_argument("--rate", type=float, default=100.0, help="Mensajes/s; 0 envía a máxima velocidad")
    parser.add_argument("--concurrency", type=int, default=50)
    parser.add_argument("--event-rate", type=float, default=0.02, help="Fracción de mensajes con evento crítico")
    parser.add_argument(
        "--device-type",
        choices=("all", "smart", "macro", "terminal"),
        default="all",
        help="terminal simula reportes de campo sobre medidores asociados reales",
    )
    parser.add_argument("--timeout-seconds", type=float, default=15.0)
    parser.add_argument(
        "--persistence-wait-seconds",
        type=float,
        default=60.0,
        help="tiempo máximo para confirmar la persistencia tras el envío",
    )
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    if args.messages < 1 or args.concurrency < 1 or args.rate < 0:
        parser.error("messages/concurrency deben ser positivos y rate no puede ser negativo")
    if args.persistence_wait_seconds < 0:
        parser.error("persistence-wait-seconds no puede ser negativo")
    if not 0 <= args.event_rate <= 1:
        parser.error("event-rate debe estar entre 0 y 1")
    return args


if __name__ == "__main__":
    try:
        result = asyncio.run(run(parse_args()))
    except Exception as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        raise SystemExit(1) from exc
    print(json.dumps(result, ensure_ascii=False, indent=2))
