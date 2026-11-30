import asyncio
import json
import re
from contextlib import asynccontextmanager
from time import monotonic

import httpx
from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, Response
from websockets.asyncio.client import connect as websocket_connect
from websockets.exceptions import ConnectionClosed

from app.settings import (
    ADMIN_SECURITY_URL,
    API_RATE_LIMIT_PER_MINUTE,
    DISTRIBUTED_API_URL,
    INTERNAL_SERVICE_TOKEN,
    MONITORING_URL,
    MONITORING_WS_URL,
)


ROUTES = {
    ("GET", "monitoring/overview"): "/monitoring/overview",
    ("GET", "alerts"): "/alerts",
    ("GET", "analytics/monthly-balance"): "/analytics/monthly-balance",
    ("POST", "analytics/monthly-balance/jobs"): "/analytics/monthly-balance/jobs",
}


class FixedWindowLimiter:
    def __init__(self, limit: int) -> None:
        self.limit = limit
        self.counts: dict[tuple[str, int], int] = {}

    def allow(self, client_key: str) -> bool:
        window = int(monotonic() // 60)
        key = (client_key, window)
        count = self.counts.get(key, 0)
        if count >= self.limit:
            return False
        self.counts[key] = count + 1
        if len(self.counts) > 10_000:
            self.counts = {entry: value for entry, value in self.counts.items() if entry[1] >= window}
        return True


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.client = httpx.AsyncClient(
        timeout=httpx.Timeout(connect=10, read=None, write=30, pool=10)
    )
    app.state.limiter = FixedWindowLimiter(API_RATE_LIMIT_PER_MINUTE)
    try:
        yield
    finally:
        await app.state.client.aclose()


app = FastAPI(title="AMI Public API Proxy", version="0.1.0", lifespan=lifespan)


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "service": "api-proxy"}


@app.get("/dashboard", response_class=HTMLResponse)
async def dashboard(request: Request) -> Response:
    remote = await request_backend(request, f"{MONITORING_URL}/dashboard")
    return Response(content=remote.content, status_code=remote.status_code,
                    media_type=remote.headers.get("content-type", "text/html; charset=utf-8"))


@app.websocket("/{version}/monitoring/ws")
async def proxy_monitoring_stream(websocket: WebSocket, version: str) -> None:
    if version not in {"v1", "v2"}:
        await websocket.close(code=4404, reason="Versión de API no disponible")
        return
    await websocket.accept()
    try:
        credentials = await websocket.receive_json()
        token = credentials.get("access_token") if isinstance(credentials, dict) else None
        if not isinstance(token, str) or not token:
            await websocket.close(code=4401, reason="Token de acceso requerido")
            return
        context = await authenticated_context(websocket, f"Bearer {token}")
        if context.get("role") not in {"admin", "operator"}:
            await websocket.close(code=4403, reason="Usuario sin acceso al monitoreo")
            return
        if not websocket.app.state.limiter.allow(context["username"]):
            await websocket.close(code=4429, reason="Cuota por usuario excedida")
            return

        async with websocket_connect(
            MONITORING_WS_URL,
            additional_headers={"X-Internal-Service-Token": INTERNAL_SERVICE_TOKEN},
            open_timeout=10,
        ) as backend:
            await backend.send(json.dumps(context))

            async def relay_events() -> None:
                async for message in backend:
                    await websocket.send_text(message)

            async def revalidate_user() -> None:
                while True:
                    await asyncio.sleep(30)
                    refreshed = await authenticated_context(
                        websocket, f"Bearer {token}"
                    )
                    if refreshed != context:
                        await websocket.close(
                            code=4403, reason="Los permisos del usuario cambiaron"
                        )
                        return

            relay_task = asyncio.create_task(relay_events())
            auth_task = asyncio.create_task(revalidate_user())
            done, pending = await asyncio.wait(
                {relay_task, auth_task}, return_when=asyncio.FIRST_COMPLETED
            )
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            for task in done:
                task.result()
    except HTTPException as exc:
        await websocket.close(
            code=4401 if exc.status_code == 401 else 4403,
            reason="No fue posible autenticar el usuario",
        )
    except (WebSocketDisconnect, ConnectionClosed):
        pass
    except Exception:
        await websocket.close(code=1011, reason="Gateway de monitoreo no disponible")


async def request_backend(
    request: Request,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    body: bytes | None = None,
) -> httpx.Response:
    try:
        return await request.app.state.client.request(
            request.method,
            url,
            params=request.query_params,
            content=body,
            headers=headers,
        )
    except httpx.RequestError as exc:
        raise HTTPException(status_code=503, detail="El servicio interno no está disponible") from exc


async def authenticated_context(request: Request | WebSocket, authorization: str | None) -> dict:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Autenticación Bearer requerida")
    try:
        response = await request.app.state.client.post(
            f"{ADMIN_SECURITY_URL}/internal/verify",
            headers={
                "Authorization": authorization,
                "X-Internal-Service-Token": INTERNAL_SERVICE_TOKEN,
            },
            timeout=10,
        )
    except httpx.RequestError as exc:
        raise HTTPException(status_code=503, detail="El servicio de seguridad no está disponible") from exc
    if response.status_code in (401, 403):
        raise HTTPException(status_code=401, detail="Token inválido o vencido")
    if response.status_code >= 500:
        raise HTTPException(status_code=503, detail="No fue posible validar el usuario")
    return response.json()


def apply_zone_filter(overview: dict, context: dict) -> dict:
    if context["role"] == "admin":
        return overview
    zones = set(context["zones"])
    transformers = [item for item in overview["transformers"] if item["zona"] in zones]
    zone_totals: dict[str, dict] = {}
    circuit_totals: dict[str, dict] = {}
    for item in transformers:
        for summary, key in ((zone_totals, item["zona"] or "Sin zona"), (circuit_totals, item["circuit_id"])):
            total = summary.setdefault(key, {"transformers": 0, "readings_5m": 0, "open_alerts": 0, "active_alerts": 0})
            total["transformers"] += 1
            total["readings_5m"] += item["readings_5m"]
            total["open_alerts"] += item["open_alerts"]
            total["active_alerts"] += item["active_alerts"]
    return {
        **overview,
        "transformers": transformers,
        "by_zone": [{"name": key, **value} for key, value in sorted(zone_totals.items())],
        "by_circuit": [{"name": key, **value} for key, value in sorted(circuit_totals.items())],
    }


@app.api_route("/{version}/{resource:path}", methods=["GET", "POST", "PATCH"])
async def proxy_request(version: str, resource: str, request: Request) -> Response:
    if version not in {"v1", "v2"}:
        raise HTTPException(status_code=404, detail="Versión de API no disponible")

    body = await request.body()
    if resource == "auth/token" and request.method == "POST":
        client_key = request.client.host if request.client else "unknown"
        if not request.app.state.limiter.allow(f"login:{client_key}"):
            raise HTTPException(status_code=429, detail="Cuota de autenticación excedida")
        remote = await request_backend(
            request, f"{ADMIN_SECURITY_URL}/auth/token", body=body,
            headers={"Content-Type": request.headers.get("content-type", "application/json")},
        )
        return Response(
            content=remote.content,
            status_code=remote.status_code,
            media_type=remote.headers.get("content-type", "application/json"),
            headers={"X-API-Version": version},
        )

    if resource == "admin/users" and request.method == "POST":
        context = await authenticated_context(request, request.headers.get("authorization"))
        if context["role"] != "admin":
            raise HTTPException(status_code=403, detail="Se requiere el rol admin")
        if not request.app.state.limiter.allow(context["username"]):
            raise HTTPException(status_code=429, detail="Cuota por usuario excedida")
        remote = await request_backend(
            request, f"{ADMIN_SECURITY_URL}/internal/users", body=body,
            headers={
                "Content-Type": request.headers.get("content-type", "application/json"),
                "X-Internal-Service-Token": INTERNAL_SERVICE_TOKEN,
            },
        )
        return Response(content=remote.content, status_code=remote.status_code,
                        media_type=remote.headers.get("content-type", "application/json"),
                        headers={"X-API-Version": version})

    path = resource
    job_prefix = "analytics/monthly-balance/jobs/"
    if request.method == "GET" and resource.startswith(job_prefix):
        job_id = resource[len(job_prefix):]
        if len(job_id) != 36 or any(char not in "0123456789abcdef-" for char in job_id.lower()):
            raise HTTPException(status_code=404, detail="Ruta no disponible")
        path = f"{job_prefix}{job_id}"
        route = f"/analytics/monthly-balance/jobs/{job_id}"
    elif request.method == "PATCH" and resource.startswith("alerts/"):
        event_id = resource[len("alerts/"):]
        if not re.fullmatch(r"[0-9a-fA-F-]{36}", event_id):
            raise HTTPException(status_code=404, detail="Ruta o método no disponible")
        path = "alerts"
        route = f"/alerts/{event_id}"
    elif (request.method, path) in ROUTES:
        route = ROUTES[(request.method, path)]
    else:
        raise HTTPException(status_code=404, detail="Ruta o método no disponible")

    context = await authenticated_context(request, request.headers.get("authorization"))
    client_key = context["username"]
    if not request.app.state.limiter.allow(client_key):
        raise HTTPException(status_code=429, detail="Cuota por usuario excedida; intenta de nuevo en un minuto")

    if path.startswith("analytics/") and context["role"] != "admin":
        raise HTTPException(status_code=403, detail="Se requiere el rol admin para análisis históricos")
    if request.method == "PATCH" and context["role"] not in {"admin", "operator"}:
        raise HTTPException(status_code=403, detail="Se requiere el rol admin u operator")

    backend_url = MONITORING_URL if path == "monitoring/overview" else DISTRIBUTED_API_URL
    remote = await request_backend(
        request,
        f"{backend_url}{route}",
        headers={
            "Authorization": request.headers.get("authorization", ""),
            "Content-Type": request.headers.get("content-type", "application/json"),
            **({
                "X-Internal-Service-Token": INTERNAL_SERVICE_TOKEN,
                "X-AMI-Actor": context["username"],
                "X-AMI-Role": context["role"],
                "X-AMI-Zones": json.dumps(context["zones"]),
            } if request.method == "PATCH" else {}),
        },
        body=body if request.method in {"POST", "PATCH"} else None,
    )
    if remote.status_code >= 400:
        return Response(
            content=remote.content,
            status_code=remote.status_code,
            media_type=remote.headers.get("content-type", "application/json"),
            headers={"X-API-Version": version},
        )

    result = remote.json()
    if path == "monitoring/overview":
        result = apply_zone_filter(result, context)
    elif path == "alerts" and context["role"] != "admin":
        overview_response = await request.app.state.client.get(
            f"{MONITORING_URL}/monitoring/overview", timeout=15
        )
        if overview_response.status_code >= 400:
            raise HTTPException(status_code=503, detail="No se pudo filtrar el alcance de alertas")
        overview = apply_zone_filter(overview_response.json(), context)
        allowed_transformers = {item["transformer_id"] for item in overview["transformers"]}
        alerts = [item for item in result.get("alerts", []) if item["transformer_id"] in allowed_transformers]
        result = {"count": len(alerts), "alerts": alerts}
    elif request.method == "POST" and path == "analytics/monthly-balance/jobs":
        result["status_url"] = f"/{version}/analytics/monthly-balance/jobs/{result['job_id']}"

    return Response(
        content=json.dumps(result, default=str).encode("utf-8"),
        status_code=remote.status_code,
        media_type="application/json",
        headers={"X-API-Version": version},
    )
