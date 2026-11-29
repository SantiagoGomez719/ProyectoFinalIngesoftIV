import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
import psycopg

from app.analytics import calculate_monthly_balance
from app.broker import ConfirmingPublisher
from app.contract import Accepted, Telemetry

@asynccontextmanager
async def lifespan(app: FastAPI):
    publisher = ConfirmingPublisher()
    app.state.publisher = publisher
    try:
        yield
    finally:
        await asyncio.to_thread(publisher.close)


app = FastAPI(title="AMI Distributed Ingestion API", version="0.1.0", lifespan=lifespan)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "implementation": "distributed"}


@app.post("/telemetry", response_model=Accepted, status_code=202)
def receive_telemetry(message: Telemetry, request: Request) -> Accepted:
    try:
        request.app.state.publisher.publish(message)
    except Exception as exc:
        raise HTTPException(status_code=503, detail="No fue posible confirmar el mensaje en RabbitMQ") from exc
    return Accepted(event_id=message.event_id, status="queued")


@app.get("/analytics/monthly-balance")
def monthly_balance() -> dict:
    try:
        return calculate_monthly_balance("distributed")
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail="No fue posible calcular el balance mensual") from exc
