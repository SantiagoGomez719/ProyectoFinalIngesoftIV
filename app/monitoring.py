from collections import defaultdict

import psycopg
from fastapi import APIRouter, HTTPException
from fastapi.responses import HTMLResponse
from psycopg.rows import dict_row

from app.settings import RELATIONAL_DATABASE_URL, TIMESERIES_DATABASE_URL


router = APIRouter(tags=["monitoring"])


@router.get("/monitoring/overview")
def monitoring_overview() -> dict:
    try:
        with psycopg.connect(RELATIONAL_DATABASE_URL, row_factory=dict_row) as connection:
            transformers = connection.execute(
                """SELECT t.transformer_id, t.circuit_id, c.zona,
                          t.latitud, t.longitud, t.barrio,
                          s.last_event_id AS last_critical_event_id,
                          s.ts AS last_critical_event_at,
                          s.event_code AS last_critical_event_code,
                          s.severity AS last_critical_severity
                   FROM transformadores t
                   JOIN circuitos c USING (circuit_id)
                   LEFT JOIN ami_estado_actual s USING (transformer_id)
                   ORDER BY c.circuit_id, t.transformer_id"""
            ).fetchall()
            alerts = connection.execute(
                """SELECT transformer_id,
                          COUNT(*) FILTER (WHERE status = 'OPEN') AS open_alerts,
                          COUNT(*) FILTER (WHERE status IN ('OPEN', 'ACKNOWLEDGED')) AS active_alerts,
                          MAX(ts) AS last_alert_at
                   FROM ami_alertas
                   WHERE status IN ('OPEN', 'ACKNOWLEDGED')
                   GROUP BY transformer_id"""
            ).fetchall()

        with psycopg.connect(TIMESERIES_DATABASE_URL, row_factory=dict_row) as connection:
            readings = connection.execute(
                """SELECT transformer_id, COUNT(*) AS readings_5m,
                          MAX(ts) AS last_reading_at
                   FROM ami_lecturas
                   WHERE ts >= CURRENT_TIMESTAMP - INTERVAL '5 minutes'
                   GROUP BY transformer_id"""
            ).fetchall()
    except psycopg.Error as exc:
        raise HTTPException(
            status_code=503,
            detail="No fue posible consultar el estado operativo; verifica las bases y las migraciones 003/009/011",
        ) from exc

    reading_by_transformer = {row["transformer_id"]: row for row in readings}
    alerts_by_transformer = {row["transformer_id"]: row for row in alerts}
    by_zone = defaultdict(lambda: {"transformers": 0, "readings_5m": 0, "open_alerts": 0, "active_alerts": 0})
    by_circuit = defaultdict(lambda: {"transformers": 0, "readings_5m": 0, "open_alerts": 0, "active_alerts": 0})
    devices = []
    for transformer in transformers:
        transformer_id = transformer["transformer_id"]
        reading = reading_by_transformer.get(transformer_id, {})
        alert = alerts_by_transformer.get(transformer_id, {})
        item = {
            **transformer,
            "readings_5m": reading.get("readings_5m", 0),
            "last_reading_at": reading.get("last_reading_at"),
            "open_alerts": alert.get("open_alerts", 0),
            "active_alerts": alert.get("active_alerts", 0),
            "last_alert_at": alert.get("last_alert_at"),
        }
        devices.append(item)
        for summary, key in ((by_zone, transformer["zona"] or "Sin zona"), (by_circuit, transformer["circuit_id"])):
            summary[key]["transformers"] += 1
            summary[key]["readings_5m"] += item["readings_5m"]
            summary[key]["open_alerts"] += item["open_alerts"]
            summary[key]["active_alerts"] += item["active_alerts"]

    return {
        "window_minutes": 5,
        "transformers": devices,
        "by_zone": [{"name": key, **value} for key, value in sorted(by_zone.items())],
        "by_circuit": [{"name": key, **value} for key, value in sorted(by_circuit.items())],
    }


@router.get("/dashboard", response_class=HTMLResponse)
def dashboard() -> str:
    return """<!doctype html>
<html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Monitoreo AMI</title><style>
body{font:15px system-ui,sans-serif;margin:2rem;background:#f4f7fb;color:#172033}h1{margin-bottom:.25rem}
.muted{color:#5b6577}.cards{display:flex;gap:1rem;flex-wrap:wrap;margin:1.2rem 0}.card{background:white;padding:1rem 1.4rem;border-radius:12px;min-width:150px;box-shadow:0 2px 12px #14213d12}
.value{font-size:1.7rem;font-weight:700}section{background:white;padding:1rem;border-radius:12px;margin:1rem 0;overflow:auto}table{border-collapse:collapse;width:100%;min-width:600px}th,td{text-align:left;padding:.65rem;border-bottom:1px solid #e6eaf0}th{color:#5b6577}
.alert{color:#a32626;font-weight:700}.ok{color:#087443}#error{color:#a32626}
.geo{width:100%;min-width:650px;height:auto;max-height:480px;background:#f8fafc;border:1px solid #e6eaf0;border-radius:10px}.legend{display:flex;gap:1rem;color:#5b6577;font-size:.9rem}.legend span{display:flex;align-items:center;gap:.35rem}.dot{width:.75rem;height:.75rem;border-radius:50%;display:inline-block}
</style></head><body><h1>Monitoreo operativo AMI</h1><div class="muted">Telemetría recibida en los últimos 5 minutos y alertas activas.</div>
<section id="login"><h2>Iniciar sesión</h2><form id="loginForm"><label>Usuario <input name="username" autocomplete="username" required></label> <label>Contraseña <input name="password" type="password" autocomplete="current-password" required></label> <button>Entrar</button></form><div id="loginError" class="alert"></div></section>
<div id="dashboardContent" hidden><button id="logout" type="button">Cerrar sesión</button>
<div id="error"></div><div class="cards"><div class="card">Transformadores<div class="value" id="transformers">—</div></div><div class="card">Lecturas recientes<div class="value" id="readings">—</div></div><div class="card">Alertas activas<div class="value alert" id="alerts">—</div></div></div>
<section><h2>Mapa operativo</h2><div class="muted">Ubicación relativa según las coordenadas del catálogo.</div><div class="legend"><span><i class="dot" style="background:#087443"></i>Sin alarma activa</span><span><i class="dot" style="background:#c62828"></i>Con alarma activa</span></div><svg id="geoMap" class="geo" viewBox="0 0 900 460" role="img" aria-label="Ubicación relativa de transformadores"></svg></section>
<section><h2>Estado por zona</h2><table><thead><tr><th>Zona</th><th>Transformadores</th><th>Lecturas / 5 min</th><th>Alertas activas</th></tr></thead><tbody id="zones"></tbody></table></section>
<section><h2>Transformadores</h2><table><thead><tr><th>Transformador</th><th>Circuito</th><th>Zona</th><th>Severidad último evento</th><th>Último evento crítico</th><th>Lecturas / 5 min</th><th>Última lectura</th><th>Alertas abiertas</th><th>Alertas activas</th></tr></thead><tbody id="devices"></tbody></table></section>
<section><h2>Alertas recientes</h2><table><thead><tr><th>Fecha</th><th>Transformador</th><th>Evento</th><th>Severidad</th><th>Estado</th><th>Reconocida por</th><th>Cerrada por</th><th>Acción</th></tr></thead><tbody id="alertRows"></tbody></table></section>
<div class="muted"><span id="connectionStatus">Canal de eventos desconectado</span>. <span id="updated"></span></div>
 </div>
<script>
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fmt=v=>v?new Date(v).toLocaleString():"Sin actividad reciente";
function renderMap(items){const points=items.filter(x=>x.latitud!==null&&x.longitud!==null&&x.latitud!==''&&x.longitud!==''&&Number.isFinite(Number(x.latitud))&&Number.isFinite(Number(x.longitud)));const svg=document.querySelector('#geoMap');if(!points.length){svg.innerHTML='<text x="450" y="230" text-anchor="middle" fill="#5b6577">El catálogo no tiene coordenadas disponibles.</text>';return}const lats=points.map(x=>Number(x.latitud)),lons=points.map(x=>Number(x.longitud));const minLat=Math.min(...lats),maxLat=Math.max(...lats),minLon=Math.min(...lons),maxLon=Math.max(...lons),spanLat=maxLat-minLat||1,spanLon=maxLon-minLon||1;const marks=points.map(x=>{const cx=45+(Number(x.longitud)-minLon)/spanLon*810,cy=35+(maxLat-Number(x.latitud))/spanLat*390,color=x.active_alerts?'#c62828':'#087443',tip=esc(`${x.transformer_id} · ${x.zona||'Sin zona'} · ${x.active_alerts?'Alarma activa':'Sin alarma activa'} · ${x.last_critical_event_code||'Sin evento crítico reciente'}`);return `<circle cx="${cx.toFixed(1)}" cy="${cy.toFixed(1)}" r="8" fill="${color}" stroke="white" stroke-width="2"><title>${tip}</title></circle>`}).join('');svg.innerHTML='<rect x="0" y="0" width="900" height="460" rx="10" fill="#f8fafc"/><path d="M30 230H870M450 20V440" stroke="#e2e8f0" stroke-width="1"/>'+marks}
let accessToken=sessionStorage.getItem('ami_access_token');let userRole=sessionStorage.getItem('ami_role');let monitorSocket=null;let reconnectTimer=null;
function setSession(token,role){accessToken=token;userRole=role;sessionStorage.setItem('ami_access_token',token);sessionStorage.setItem('ami_role',role);document.querySelector('#login').hidden=true;document.querySelector('#dashboardContent').hidden=false;refresh();connectMonitor()}
document.querySelector('#loginForm').addEventListener('submit',async e=>{e.preventDefault();const form=new FormData(e.currentTarget);try{const r=await fetch('/v1/auth/token',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({username:form.get('username'),password:form.get('password')})});const data=await r.json();if(!r.ok)throw Error(data.detail||r.status);setSession(data.access_token,data.role)}catch(err){document.querySelector('#loginError').textContent=err.message}});
document.querySelector('#logout').addEventListener('click',()=>{sessionStorage.removeItem('ami_access_token');sessionStorage.removeItem('ami_role');accessToken=null;userRole=null;if(reconnectTimer)clearTimeout(reconnectTimer);if(monitorSocket)monitorSocket.close();document.querySelector('#dashboardContent').hidden=true;document.querySelector('#login').hidden=false});
document.querySelector('#alertRows').addEventListener('click',async e=>{const button=e.target.closest('button[data-event][data-status]');if(!button||!accessToken)return;button.disabled=true;try{const response=await fetch(`/v1/alerts/${encodeURIComponent(button.dataset.event)}`,{method:'PATCH',headers:{Authorization:`Bearer ${accessToken}`,'Content-Type':'application/json'},body:JSON.stringify({status:button.dataset.status})});const body=await response.json();if(!response.ok)throw Error(body.detail||response.status);await refresh()}catch(error){document.querySelector('#error').textContent='No se pudo actualizar la alerta: '+error.message;button.disabled=false}});
async function refresh(){if(!accessToken)return;try{const r=await fetch('/v1/monitoring/overview',{headers:{Authorization:`Bearer ${accessToken}`}});if(r.status===401){document.querySelector('#logout').click();return}if(!r.ok)throw Error((await r.json()).detail||r.status);const d=await r.json();const alertResponse=await fetch('/v1/alerts?limit=100',{headers:{Authorization:`Bearer ${accessToken}`}});if(alertResponse.status===401){document.querySelector('#logout').click();return}if(!alertResponse.ok)throw Error((await alertResponse.json()).detail||alertResponse.status);const alertData=await alertResponse.json();
document.querySelector('#error').textContent='';document.querySelector('#transformers').textContent=d.transformers.length;
document.querySelector('#readings').textContent=d.transformers.reduce((s,x)=>s+x.readings_5m,0);
document.querySelector('#alerts').textContent=d.transformers.reduce((s,x)=>s+x.active_alerts,0);
renderMap(d.transformers);
document.querySelector('#zones').innerHTML=d.by_zone.map(x=>`<tr><td>${esc(x.name)}</td><td>${x.transformers}</td><td>${x.readings_5m}</td><td class="${x.active_alerts?'alert':'ok'}">${x.active_alerts}</td></tr>`).join('');
document.querySelector('#devices').innerHTML=d.transformers.map(x=>`<tr><td>${esc(x.transformer_id)}</td><td>${esc(x.circuit_id)}</td><td>${esc(x.zona||'Sin zona')}</td><td class="${x.last_critical_severity?'alert':'ok'}">${esc(x.last_critical_severity||'—')}</td><td>${esc(x.last_critical_event_code||'Sin eventos críticos')} · ${esc(fmt(x.last_critical_event_at))}</td><td>${x.readings_5m}</td><td>${esc(fmt(x.last_reading_at))}</td><td class="${x.open_alerts?'alert':'ok'}">${x.open_alerts}</td><td class="${x.active_alerts?'alert':'ok'}">${x.active_alerts}</td></tr>`).join('');
document.querySelector('#alertRows').innerHTML=alertData.alerts.map(x=>{const action=userRole==='admin'||userRole==='operator';const button=x.status==='OPEN'&&action?`<button data-event="${esc(x.event_id)}" data-status="ACKNOWLEDGED">Reconocer</button>`:x.status==='ACKNOWLEDGED'&&action?`<button data-event="${esc(x.event_id)}" data-status="CLOSED">Cerrar</button>`:'—';return `<tr><td>${esc(fmt(x.ts))}</td><td>${esc(x.transformer_id)}</td><td>${esc(x.event_code)}</td><td>${esc(x.severity)}</td><td>${esc(x.status)}</td><td>${esc(x.acknowledged_by||'—')} ${esc(fmt(x.acknowledged_at))}</td><td>${esc(x.closed_by||'—')} ${esc(fmt(x.closed_at))}</td><td>${button}</td></tr>`}).join('');
document.querySelector('#updated').textContent='Actualizado '+new Date().toLocaleTimeString();}catch(e){document.querySelector('#error').textContent='No se pudo actualizar: '+e.message}}
function connectMonitor(){if(!accessToken)return;if(monitorSocket)monitorSocket.close();const scheme=location.protocol==='https:'?'wss:':'ws:';monitorSocket=new WebSocket(`${scheme}//${location.host}/v1/monitoring/ws`);monitorSocket.addEventListener('open',()=>{monitorSocket.send(JSON.stringify({access_token:accessToken}));document.querySelector('#connectionStatus').textContent='Canal de eventos conectado'});monitorSocket.addEventListener('message',event=>{const message=JSON.parse(event.data);if(message.type==='state_change')refresh()});monitorSocket.addEventListener('close',event=>{document.querySelector('#connectionStatus').textContent='Canal de eventos desconectado';if(event.code===4401||event.code===4403){document.querySelector('#logout').click();return}if(accessToken)reconnectTimer=setTimeout(connectMonitor,3000)});monitorSocket.addEventListener('error',()=>monitorSocket.close())}
if(accessToken){document.querySelector('#login').hidden=true;document.querySelector('#dashboardContent').hidden=false;refresh();connectMonitor()}
setInterval(refresh,30000);
</script></body></html>"""
