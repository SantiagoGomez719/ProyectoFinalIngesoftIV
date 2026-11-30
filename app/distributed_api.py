import asyncio
from contextlib import asynccontextmanager
from uuid import UUID

from fastapi import FastAPI, HTTPException, Request
import psycopg
from psycopg.errors import UniqueViolation

from app.alerts import router as alerts_router
from app.analytics_jobs import create_monthly_balance_job, get_monthly_balance_job
from app.analytics import calculate_monthly_balance
from app.broker import ConfirmingPublisher
from app.contract import Accepted, Telemetry
from app.events import classify_event
from app.monitoring import router as monitoring_router

@asynccontextmanager
async def lifespan(app: FastAPI):
    publisher = ConfirmingPublisher()
    app.state.publisher = publisher
    try:
        yield
    finally:
        await asyncio.to_thread(publisher.close)


app = FastAPI(title="AMI Distributed Ingestion API", version="0.1.0", lifespan=lifespan)
app.include_router(alerts_router)
app.include_router(monitoring_router)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "implementation": "distributed"}


@app.post("/telemetry", response_model=Accepted, status_code=202)
def receive_telemetry(message: Telemetry, request: Request) -> Accepted:
    try:
        rule = classify_event(message.event_code)
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail="No fue posible consultar el catálogo de eventos") from exc
    try:
        request.app.state.publisher.publish(
            message, critical=rule.is_critical, severity=rule.severity
        )
    except Exception as exc:
        raise HTTPException(status_code=503, detail="No fue posible confirmar el mensaje en RabbitMQ") from exc
    return Accepted(event_id=message.event_id, status="queued")


@app.get("/analytics/monthly-balance")
def monthly_balance() -> dict:
    try:
        return calculate_monthly_balance("distributed")
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail="No fue posible calcular el balance mensual") from exc


@app.post("/analytics/monthly-balance/jobs", status_code=202)
def submit_monthly_balance_job() -> dict:
    try:
        job_id = create_monthly_balance_job()
    except UniqueViolation as exc:
        raise HTTPException(
            status_code=409,
            detail="Ya hay un análisis anual distribuido en curso",
        ) from exc
    except Exception as exc:
        raise HTTPException(status_code=503, detail="No fue posible encolar el análisis histórico") from exc
    return {
        "job_id": str(job_id),
        "status": "PENDING",
        "status_url": f"/analytics/monthly-balance/jobs/{job_id}",
    }


@app.get("/analytics/monthly-balance/jobs/{job_id}")
def monthly_balance_job_status(job_id: UUID) -> dict:
    try:
        job = get_monthly_balance_job(job_id)
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail="No fue posible consultar el trabajo analítico") from exc
    if job is None:
        raise HTTPException(status_code=404, detail="No existe ese trabajo analítico")
    return job
