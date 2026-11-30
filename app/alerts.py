import hmac
import json
from typing import Literal
from uuid import UUID

import psycopg
from fastapi import APIRouter, Header, HTTPException, Query
from pydantic import BaseModel
from psycopg.rows import dict_row

from app.settings import INTERNAL_SERVICE_TOKEN, RELATIONAL_DATABASE_URL, TIMESERIES_DATABASE_URL


router = APIRouter(tags=["alerts"])
AlertStatus = Literal["OPEN", "ACKNOWLEDGED", "CLOSED"]


class AlertTransitionRequest(BaseModel):
    status: Literal["ACKNOWLEDGED", "CLOSED"]


@router.get("/alerts")
def recent_alerts(
    status: AlertStatus | None = None,
    limit: int = Query(default=100, ge=1, le=500),
) -> dict:
    where_clause = "WHERE status = %s" if status else ""
    parameters = (status, limit) if status else (limit,)
    try:
        with psycopg.connect(TIMESERIES_DATABASE_URL, row_factory=dict_row) as connection:
            rows = connection.execute(
                f"""SELECT event_id, meter_id, transformer_id, ts, event_code,
                           severity, status, created_at, acknowledged_by,
                           acknowledged_at, closed_by, closed_at
                    FROM ami_alertas
                    {where_clause}
                    ORDER BY ts DESC, created_at DESC
                    LIMIT %s""",
                parameters,
            ).fetchall()
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail="No fue posible consultar las alertas") from exc

    return {"count": len(rows), "alerts": rows}


@router.patch("/alerts/{event_id}")
def transition_alert(
    event_id: UUID,
    payload: AlertTransitionRequest,
    x_internal_service_token: str | None = Header(default=None),
    x_ami_actor: str | None = Header(default=None),
    x_ami_role: str | None = Header(default=None),
    x_ami_zones: str = Header(default="[]"),
) -> dict:
    if (not INTERNAL_SERVICE_TOKEN or len(INTERNAL_SERVICE_TOKEN) < 32
            or not x_internal_service_token
            or not hmac.compare_digest(x_internal_service_token, INTERNAL_SERVICE_TOKEN)):
        raise HTTPException(status_code=403, detail="Servicio interno no autorizado")
    if not x_ami_actor or x_ami_role not in {"admin", "operator"}:
        raise HTTPException(status_code=403, detail="Rol sin permiso para gestionar alertas")
    try:
        zones = json.loads(x_ami_zones)
        if not isinstance(zones, list) or any(not isinstance(zone, str) for zone in zones):
            raise ValueError("invalid zones")
    except ValueError as exc:
        raise HTTPException(status_code=403, detail="Alcance de zonas inválido") from exc

    try:
        with psycopg.connect(TIMESERIES_DATABASE_URL, row_factory=dict_row) as connection:
            alert = connection.execute(
                "SELECT event_id, transformer_id, status FROM ami_alertas WHERE event_id = %s FOR UPDATE",
                (event_id,),
            ).fetchone()
            if alert is None:
                raise HTTPException(status_code=404, detail="Alerta no encontrada")
            if x_ami_role != "admin":
                with psycopg.connect(RELATIONAL_DATABASE_URL) as catalog:
                    row = catalog.execute(
                        "SELECT c.zona FROM transformadores t JOIN circuitos c USING (circuit_id) WHERE t.transformer_id = %s",
                        (alert["transformer_id"],),
                    ).fetchone()
                if row is None or row[0] not in zones:
                    raise HTTPException(status_code=403, detail="La alerta está fuera de las zonas asignadas")

            required_status = "OPEN" if payload.status == "ACKNOWLEDGED" else "ACKNOWLEDGED"
            if alert["status"] != required_status:
                raise HTTPException(
                    status_code=409,
                    detail=f"Transición inválida desde {alert['status']} hacia {payload.status}",
                )
            if payload.status == "ACKNOWLEDGED":
                row = connection.execute(
                    """UPDATE ami_alertas SET status = 'ACKNOWLEDGED', acknowledged_by = %s,
                              acknowledged_at = CURRENT_TIMESTAMP
                       WHERE event_id = %s RETURNING event_id, transformer_id, status,
                              acknowledged_by, acknowledged_at, closed_by, closed_at""",
                    (x_ami_actor, event_id),
                ).fetchone()
            else:
                row = connection.execute(
                    """UPDATE ami_alertas SET status = 'CLOSED', closed_by = %s,
                              closed_at = CURRENT_TIMESTAMP
                       WHERE event_id = %s RETURNING event_id, transformer_id, status,
                              acknowledged_by, acknowledged_at, closed_by, closed_at""",
                    (x_ami_actor, event_id),
                ).fetchone()
    except HTTPException:
        raise
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail="No fue posible actualizar la alerta") from exc
    return row
