import asyncio
import hmac
import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime

import aio_pika
import psycopg
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from psycopg.rows import dict_row

from app.settings import (
    DEAD_EXCHANGE,
    INTERNAL_SERVICE_TOKEN,
    RABBITMQ_URL,
    RELATIONAL_DATABASE_URL,
    STATE_CHANGE_EXCHANGE,
    STATE_CHANGE_QUEUE,
)
from app.monitoring import router as monitoring_router
from app.state import apply_critical_state_change


logger = logging.getLogger(__name__)


async def consume_state_changes(app: FastAPI) -> None:
    while True:
        try:
            connection = await aio_pika.connect_robust(RABBITMQ_URL)
            async with connection:
                channel = await connection.channel()
                exchange = await channel.declare_exchange(
                    STATE_CHANGE_EXCHANGE,
                    aio_pika.ExchangeType.FANOUT,
                    durable=True,
                )
                queue = await channel.declare_queue(
                    STATE_CHANGE_QUEUE,
                    durable=True,
                    arguments={
                        "x-dead-letter-exchange": DEAD_EXCHANGE,
                        "x-dead-letter-routing-key": STATE_CHANGE_QUEUE,
                    },
                )
                await queue.bind(exchange)
                app.state.ready.set()
                async with queue.iterator() as messages:
                    async for message in messages:
                        try:
                            event = json.loads(message.body)
                            required = {
                                "event_id", "meter_id", "transformer_id", "timestamp",
                                "event_code", "severity",
                            }
                            if not required.issubset(event) or event["severity"] not in {
                                "WARNING", "CRITICAL"
                            }:
                                raise ValueError("Evento de estado inválido")
                        except (json.JSONDecodeError, TypeError, ValueError):
                            await message.reject(requeue=False)
                            continue
                        async with message.process(requeue=True):
                            state = await asyncio.to_thread(
                                apply_critical_state_change, event
                            )
                            if state is None:
                                continue
                            for subscriber in tuple(app.state.subscribers):
                                await subscriber.put(state)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            app.state.ready.clear()
            logger.error(
                "Se perdió el consumidor de cambios críticos; error=%s",
                type(exc).__name__,
            )
            await asyncio.sleep(3)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.subscribers = set()
    app.state.ready = asyncio.Event()
    consumer = asyncio.create_task(consume_state_changes(app))
    try:
        await asyncio.wait_for(app.state.ready.wait(), timeout=60)
        yield
    finally:
        consumer.cancel()
        try:
            await consumer
        except asyncio.CancelledError:
            pass


app = FastAPI(title="AMI Real-time Monitoring Gateway", version="0.1.0", lifespan=lifespan)
app.include_router(monitoring_router)


@app.get("/health")
def health() -> dict:
    if not app.state.ready.is_set():
        return {"status": "starting", "service": "monitoring-gateway"}
    try:
        with psycopg.connect(RELATIONAL_DATABASE_URL) as connection:
            connection.execute("SELECT 1 FROM ami_estado_actual LIMIT 0")
    except psycopg.Error:
        return {"status": "starting", "service": "monitoring-gateway"}
    return {"status": "ok", "service": "monitoring-gateway"}


def current_state_snapshot(zones: list[str], is_admin: bool) -> list[dict]:
    if not is_admin and not zones:
        return []
    where = "" if is_admin else "WHERE c.zona = ANY(%s)"
    parameters = () if is_admin else (zones,)
    with psycopg.connect(RELATIONAL_DATABASE_URL, row_factory=dict_row) as connection:
        rows = connection.execute(
            f"""SELECT s.event_id, s.meter_id, s.transformer_id, s.circuit_id,
                       c.zona, s.ts, s.voltage_rms, s.active_power,
                       s.cumulative_kwh, s.event_code, s.severity
                FROM ami_estado_actual s
                JOIN transformadores t USING (transformer_id)
                JOIN circuitos c USING (circuit_id)
                {where}
                ORDER BY s.ts DESC""",
            parameters,
        ).fetchall()
    snapshot = []
    for row in rows:
        item = dict(row)
        item["event_id"] = str(item["event_id"])
        item["timestamp"] = item.pop("ts").isoformat()
        snapshot.append(item)
    return snapshot


@app.websocket("/monitoring/ws")
async def monitoring_stream(websocket: WebSocket) -> None:
    await websocket.accept()
    supplied_key = websocket.headers.get("x-internal-service-token", "")
    if len(INTERNAL_SERVICE_TOKEN) < 32 or not hmac.compare_digest(
        supplied_key, INTERNAL_SERVICE_TOKEN
    ):
        await websocket.close(code=4403, reason="Servicio interno no autorizado")
        return

    try:
        context = await websocket.receive_json()
        role = context.get("role")
        zones = context.get("zones", [])
        if role not in {"admin", "operator"} or not isinstance(zones, list):
            await websocket.close(code=4401, reason="Contexto de usuario inválido")
            return
        zones = [zone for zone in zones if isinstance(zone, str)]
        is_admin = role == "admin"
        subscriber: asyncio.Queue = asyncio.Queue()
        app.state.subscribers.add(subscriber)
        snapshot = await asyncio.to_thread(current_state_snapshot, zones, is_admin)
        await websocket.send_json({
            "type": "snapshot",
            "created_at": datetime.now().isoformat(),
            "states": snapshot,
        })

        while True:
            try:
                event = await asyncio.wait_for(subscriber.get(), timeout=30)
            except TimeoutError:
                await websocket.send_json({"type": "heartbeat"})
                continue
            if is_admin or event["zona"] in zones:
                await websocket.send_json({"type": "state_change", "event": event})
    except (WebSocketDisconnect, RuntimeError):
        pass
    except (psycopg.Error, json.JSONDecodeError):
        await websocket.close(code=1011, reason="No fue posible consultar el estado")
    finally:
        if "subscriber" in locals():
            app.state.subscribers.discard(subscriber)
