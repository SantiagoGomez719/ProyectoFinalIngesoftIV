from fastapi import FastAPI, HTTPException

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
