from fastapi import FastAPI, HTTPException
import psycopg

from app.analytics import calculate_monthly_balance
from app.broker import publish
from app.contract import Accepted, Telemetry

app = FastAPI(title="AMI Distributed Ingestion API", version="0.1.0")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "implementation": "distributed"}


@app.post("/telemetry", response_model=Accepted, status_code=202)
def receive_telemetry(message: Telemetry) -> Accepted:
    try:
        publish(message)
    except Exception as exc:
        raise HTTPException(status_code=503, detail="No fue posible confirmar el mensaje en RabbitMQ") from exc
    return Accepted(event_id=message.event_id, status="queued")


@app.get("/analytics/monthly-balance")
def monthly_balance() -> dict:
    try:
        return calculate_monthly_balance("distributed")
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail="No fue posible calcular el balance mensual") from exc
