from fastapi import FastAPI, HTTPException
import psycopg

from app.alerts import router as alerts_router
from app.analytics import calculate_monthly_balance
from app.contract import Accepted, Telemetry
from app.events import classify_event
from app.monitoring import router as monitoring_router
from app.state import apply_critical_state_change, state_change_payload
from app.store import persist_telemetry

app = FastAPI(title="AMI Monolith Baseline", version="0.1.0")
app.include_router(alerts_router)
app.include_router(monitoring_router)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "implementation": "monolith"}


@app.post("/telemetry", response_model=Accepted, status_code=201)
def receive_telemetry(message: Telemetry) -> Accepted:
    try:
        rule = classify_event(message.event_code)
        inserted = persist_telemetry(
            message, "monolith", critical=rule.is_critical, severity=rule.severity
        )
        if rule.is_critical:
            apply_critical_state_change(state_change_payload(message, rule.severity))
    except Exception as exc:
        raise HTTPException(
            status_code=503,
            detail="No fue posible persistir la lectura y actualizar el estado de red",
        ) from exc
    return Accepted(
        event_id=message.event_id,
        status="persisted" if inserted else "duplicate_ignored",
    )


@app.get("/analytics/monthly-balance")
def monthly_balance() -> dict:
    try:
        return calculate_monthly_balance("monolith")
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail="No fue posible calcular el balance mensual") from exc
