from typing import Literal

import psycopg
from fastapi import APIRouter, HTTPException, Query
from psycopg.rows import dict_row

from app.settings import TIMESERIES_DATABASE_URL


router = APIRouter(tags=["alerts"])
AlertStatus = Literal["OPEN", "ACKNOWLEDGED", "CLOSED"]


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
                           severity, status, created_at
                    FROM ami_alertas
                    {where_clause}
                    ORDER BY ts DESC, created_at DESC
                    LIMIT %s""",
                parameters,
            ).fetchall()
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail="No fue posible consultar las alertas") from exc

    return {"count": len(rows), "alerts": rows}
