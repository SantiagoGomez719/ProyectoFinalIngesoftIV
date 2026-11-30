from __future__ import annotations

import argparse
import asyncio
import json
import math
import random
import sqlite3
import statistics
import sys
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from time import monotonic, perf_counter
from uuid import UUID, uuid4

import httpx
import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.settings import RELATIONAL_DATABASE_URL, TIMESERIES_DATABASE_URL


EVENT_CODES = ("VOLTAGE_SAG", "OVERLOAD", "LAST_GASP", "TAMPER", "FRAUD")
FIELD_EVENT_CODES = ("VOLTAGE_SAG", "OVERLOAD", "LAST_GASP", "TAMPER", "FRAUD")


@dataclass(frozen=True)
class SimulatedDevice:
    meter_id: str
    transformer_id: str
    is_macro: bool
    device_type: str


class TerminalSpool:
    def __init__(self, path: Path) -> None:
        path = path.expanduser()
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self.connection = sqlite3.connect(path)
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=FULL")
        self.connection.execute(
            """CREATE TABLE IF NOT EXISTS pending_events (
                   event_id TEXT PRIMARY KEY,
                   payload TEXT NOT NULL,
                   attempts INTEGER NOT NULL DEFAULT 0,
                   last_error TEXT,
                   created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                   updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
               )"""
        )
        self.connection.commit()
        try:
            path.chmod(0o600)
        except OSError:
            pass

    def store(self, payload: dict) -> None:
        self.connection.execute(
            "INSERT INTO pending_events (event_id, payload) VALUES (?, ?) "
            "ON CONFLICT (event_id) DO NOTHING",
            (payload["event_id"], json.dumps(payload, separators=(",", ":"))),
        )
        self.connection.commit()

    def pending(self) -> list[dict]:
        rows = self.connection.execute(
            "SELECT payload FROM pending_events ORDER BY created_at, event_id"
        ).fetchall()
        return [json.loads(row[0]) for row in rows]

    def record_attempt(self, event_id: str, error: str) -> None:
        self.connection.execute(
            """UPDATE pending_events
               SET attempts = attempts + 1, last_error = ?, updated_at = CURRENT_TIMESTAMP
               WHERE event_id = ?""",
            (error[:1000], event_id),
        )
        self.connection.commit()

    def acknowledge(self, event_id: str) -> None:
        self.connection.execute("DELETE FROM pending_events WHERE event_id = ?", (event_id,))
        self.connection.commit()

    def count(self) -> int:
        return self.connection.execute("SELECT COUNT(*) FROM pending_events").fetchone()[0]

    def close(self) -> None:
        self.connection.close()


def load_devices(device_type: str) -> list[SimulatedDevice]:
    queries = {
        "all": """
            SELECT meter_id, transformer_id, FALSE AS is_macro, 'smart' AS device_type
            FROM medidores
            UNION ALL
            SELECT macromedidor_id AS meter_id, transformer_id, TRUE AS is_macro,
                   'macro' AS device_type
            FROM transformadores
            UNION ALL
            SELECT meter_id, transformer_id, FALSE AS is_macro, 'terminal' AS device_type
            FROM medidores
            ORDER BY 2, 4, 1
        """,
        "smart": """
            SELECT meter_id, transformer_id, FALSE AS is_macro, 'smart' AS device_type
            FROM medidores ORDER BY transformer_id, meter_id
        """,
        "macro": """
            SELECT macromedidor_id AS meter_id, transformer_id, TRUE AS is_macro,
                   'macro' AS device_type
            FROM transformadores ORDER BY transformer_id, macromedidor_id
        """,
        "terminal": """
            SELECT meter_id, transformer_id, FALSE AS is_macro, 'terminal' AS device_type
            FROM medidores ORDER BY transformer_id, meter_id
        """,
    }
    with psycopg.connect(RELATIONAL_DATABASE_URL) as connection:
        rows = connection.execute(queries[device_type]).fetchall()
    return [SimulatedDevice(*row) for row in rows]


def make_payload(
    device: SimulatedDevice,
    cumulative_kwh: dict[str, float],
    rng: random.Random,
    event_rate: float,
    *,
    field_terminal: bool = False,
) -> dict:
    meter_id = device.meter_id
    transformer_id = device.transformer_id
    is_macro = device.is_macro
    field_terminal = field_terminal or device.device_type == "terminal"
    event_code = (
        rng.choice(FIELD_EVENT_CODES if field_terminal else EVENT_CODES)
        if rng.random() < event_rate
        else "NORMAL"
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
    with psycopg.connect(
        TIMESERIES_DATABASE_URL,
        connect_timeout=5,
        options="-c statement_timeout=15000",
    ) as connection:
        rows = connection.execute(
            """SELECT event_id, COUNT(*)
               FROM ami_lecturas
               WHERE event_id = ANY(%s)
               GROUP BY event_id""",
            (event_ids,),
        ).fetchall()
    return {str(event_id): count for event_id, count in rows}


async def consume_queue_items(
    queue: asyncio.Queue,
    process_item: Callable[[dict], Awaitable[None]],
    on_error: Callable[[Exception], None],
    on_processed: Callable[[], None],
) -> None:
    while True:
        item = await queue.get()
        if item is None:
            queue.task_done()
            return

        try:
            await process_item(item)
        except Exception as exc:
            on_error(exc)
        finally:
            queue.task_done()
            on_processed()


async def run(args: argparse.Namespace) -> dict:
    spool = TerminalSpool(args.spool_path) if args.device_type in {"all", "terminal"} else None
    try:
        return await _run(args, spool)
    finally:
        if spool is not None:
            spool.close()


async def _run(args: argparse.Namespace, spool: TerminalSpool | None) -> dict:
    devices = load_devices(args.device_type) if args.messages else []
    if args.messages and not devices:
        raise RuntimeError("No hay dispositivos en medidores/transformadores; carga primero los catálogos CSV")

    rng = random.Random(args.seed)
    energy_by_meter: dict[str, float] = {}
    queue: asyncio.Queue = asyncio.Queue(maxsize=args.concurrency * 2)
    latencies_ms: list[float] = []
    statuses: Counter[str] = Counter()
    event_counts: Counter[str] = Counter()
    success_count = 0
    failed_count = 0
    retry_count = 0
    processed_count = 0
    sender_errors: list[str] = []
    event_ids: list[UUID] = []
    device_counts: Counter[str] = Counter()
    pending_events = spool.pending() if spool is not None else []
    expected_messages = args.messages + len(pending_events)
    progress_interval = max(1, math.ceil(expected_messages / 10))

    limits = httpx.Limits(
        max_connections=args.concurrency,
        max_keepalive_connections=args.concurrency,
    )
    timeout = httpx.Timeout(args.timeout_seconds)

    async with httpx.AsyncClient(limits=limits, timeout=timeout) as client:
        async def process_item(item: dict) -> None:
            nonlocal success_count, failed_count, retry_count
            delivered = False
            for attempt in range(args.max_retries + 1):
                started = perf_counter()
                retryable = False
                try:
                    response = await asyncio.wait_for(
                        client.post(args.url, json=item),
                        timeout=args.timeout_seconds,
                    )
                    statuses[str(response.status_code)] += 1
                    delivered = 200 <= response.status_code < 300
                    retryable = response.status_code in (408, 425, 429) or response.status_code >= 500
                    error = f"http_{response.status_code}"
                except (httpx.HTTPError, TimeoutError) as exc:
                    statuses["error"] += 1
                    retryable = True
                    error = type(exc).__name__
                finally:
                    latencies_ms.append((perf_counter() - started) * 1000)

                if delivered:
                    success_count += 1
                    if spool is not None:
                        spool.acknowledge(item["event_id"])
                    break
                if spool is not None:
                    spool.record_attempt(item["event_id"], error)
                if not retryable or attempt == args.max_retries:
                    failed_count += 1
                    break
                retry_count += 1
                await asyncio.sleep(min(args.retry_delay_seconds * (2**attempt), 10.0))

        def record_sender_error(exc: Exception) -> None:
            nonlocal failed_count
            failed_count += 1
            message = f"{type(exc).__name__}: {exc}"[:500]
            sender_errors.append(message)
            print(f"Error inesperado procesando una lectura: {message}", file=sys.stderr, flush=True)

        def report_processed() -> None:
            nonlocal processed_count
            processed_count += 1
            if (
                processed_count % progress_interval == 0
                or processed_count == expected_messages
            ):
                print(
                    f"Respuestas HTTP procesadas: {processed_count}/{expected_messages}",
                    file=sys.stderr,
                    flush=True,
                )

        async def sender() -> None:
            await consume_queue_items(queue, process_item, record_sender_error, report_processed)

        workers = [asyncio.create_task(sender()) for _ in range(args.concurrency)]
        started_at = perf_counter()

        if pending_events:
            for payload in pending_events:
                event_ids.append(UUID(payload["event_id"]))
                event_counts[payload["event_code"]] += 1
                device_counts["terminal"] += 1
                await queue.put(payload)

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
            if spool is not None and device.device_type == "terminal":
                spool.store(payload)
            event_ids.append(UUID(payload["event_id"]))
            event_counts[payload["event_code"]] += 1
            device_counts[device.device_type] += 1
            await queue.put(payload)

        retry_backoff_budget = sum(
            min(args.retry_delay_seconds * (2**attempt), 10.0)
            for attempt in range(args.max_retries)
        )
        queue_drain_timeout = max(
            30.0,
            3 * (args.timeout_seconds * (args.max_retries + 1) + retry_backoff_budget),
        )
        try:
            await asyncio.wait_for(queue.join(), timeout=queue_drain_timeout)
        except TimeoutError as exc:
            for worker in workers:
                worker.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
            raise RuntimeError(
                "Se agotó el tiempo esperando las respuestas HTTP "
                f"({processed_count}/{expected_messages} procesadas)."
            ) from exc
        elapsed_seconds = perf_counter() - started_at
        for _ in workers:
            await queue.put(None)
        await asyncio.gather(*workers)

    print(
        f"Envío HTTP terminado ({success_count} exitosos, {failed_count} fallidos); "
        f"verificando persistencia de {len(event_ids)} lecturas.",
        file=sys.stderr,
        flush=True,
    )
    persistence_started = monotonic()
    persistence_deadline = persistence_started + args.persistence_wait_seconds
    persistence_error = None
    try:
        persisted = await asyncio.to_thread(read_persisted_events, event_ids)
        print(
            f"Persistencia observada: {len(persisted)}/{len(event_ids)}",
            file=sys.stderr,
            flush=True,
        )
        while len(persisted) < len(event_ids) and monotonic() < persistence_deadline:
            await asyncio.sleep(1)
            persisted = await asyncio.to_thread(read_persisted_events, event_ids)
            print(
                f"Persistencia observada: {len(persisted)}/{len(event_ids)}",
                file=sys.stderr,
                flush=True,
            )
    except psycopg.Error as exc:
        persisted = {}
        persistence_error = str(exc)[:500]
    persistence_wait_seconds = monotonic() - persistence_started

    ordered = sorted(latencies_ms)
    p95_index = max(0, math.ceil(0.95 * len(ordered)) - 1)
    logical_messages = len(event_ids)
    denominator = max(logical_messages, 1)
    return {
        "target": args.url,
        "device_type": args.device_type,
        "devices_available": len(devices),
        "devices_available_by_type": dict(Counter(device.device_type for device in devices)),
        "messages_by_device_type": dict(device_counts),
        "messages_attempted": len(event_ids),
        "messages_succeeded": success_count,
        "messages_failed": failed_count,
        "retry_attempts": retry_count,
        "messages_persisted": len(persisted),
        "messages_missing_in_database": len(event_ids) - len(persisted) if persistence_error is None else None,
        "database_persistence_rate_pct": (
            round(100 * len(persisted) / denominator, 3) if persistence_error is None else None
        ),
        "persistence_check_error": persistence_error,
        "persistence_wait_seconds": round(persistence_wait_seconds, 3),
        "success_rate_pct": round(100 * success_count / denominator, 3),
        "missing_rate_pct": round(100 * failed_count / denominator, 3),
        "event_rate_requested": args.event_rate,
        "event_counts": dict(event_counts),
        "duration_seconds": round(elapsed_seconds, 3),
        "throughput_success_per_second": round(success_count / elapsed_seconds, 2),
        "latency_mean_ms": round(statistics.fmean(ordered), 2) if ordered else 0,
        "latency_p95_ms": round(ordered[p95_index], 2) if ordered else 0,
        "http_statuses": dict(statuses),
        "sender_errors": sender_errors,
        "seed": args.seed,
        "terminal_spool_pending": spool.count() if spool is not None else 0,
        "terminal_spool_path": str(spool.path) if spool is not None else None,
    }


def parse_args(default_device_type: str = "all", fixed_device_type: str | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Genera carga AMI concurrente contra una API")
    parser.add_argument("--url", required=True, help="URL completa de POST /telemetry")
    parser.add_argument("--messages", type=int, default=1000)
    parser.add_argument("--rate", type=float, default=100.0, help="Mensajes/s; 0 envía a máxima velocidad")
    parser.add_argument("--concurrency", type=int, default=50)
    parser.add_argument("--event-rate", type=float, default=0.02, help="Fracción de mensajes con evento crítico")
    parser.add_argument(
        "--device-type",
        choices=("all", "smart", "macro", "terminal"),
        default=default_device_type,
        help="all combina medidores inteligentes, macromedidores y terminales de campo",
    )
    parser.add_argument("--timeout-seconds", type=float, default=15.0)
    parser.add_argument(
        "--persistence-wait-seconds",
        type=float,
        default=60.0,
        help="tiempo máximo para confirmar la persistencia tras el envío",
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--max-retries", type=int, default=3)
    parser.add_argument("--retry-delay-seconds", type=float, default=0.5)
    parser.add_argument(
        "--drain-spool-only",
        action="store_true",
        help="terminal: reintenta solo reportes persistidos previamente, sin generar nuevos",
    )
    parser.add_argument(
        "--spool-path",
        type=Path,
        default=Path.home() / ".ami_terminal_spool.sqlite3",
        help="SQLite local durable para reportes terminales pendientes",
    )
    args = parser.parse_args()
    if fixed_device_type and args.device_type != fixed_device_type:
        parser.error(f"Este ejecutable solo simula {fixed_device_type}")

    if args.drain_spool_only:
        if fixed_device_type != "terminal":
            parser.error("drain-spool-only solo está disponible en el simulador terminal")
        args.messages = 0
    if args.messages < 1 and not args.drain_spool_only or args.concurrency < 1 or args.rate < 0:
        parser.error("messages/concurrency deben ser positivos y rate no puede ser negativo")
    if args.persistence_wait_seconds < 0:
        parser.error("persistence-wait-seconds no puede ser negativo")
    if args.max_retries < 0 or args.retry_delay_seconds < 0:
        parser.error("max-retries y retry-delay-seconds no pueden ser negativos")
    if not 0 <= args.event_rate <= 1:
        parser.error("event-rate debe estar entre 0 y 1")
    return args


def main(fixed_device_type: str | None = None) -> None:
    try:
        default_device_type = fixed_device_type or "all"
        args = parse_args(default_device_type, fixed_device_type)
        result = asyncio.run(run(args))
    except Exception as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        raise SystemExit(1) from exc
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
