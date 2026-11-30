# Smart Grid AMI - Proyecto Final

Base de trabajo para el proyecto integrador de Ingeniería de Software IV.

## Alcance de esta base

- `ami-monolith`: recibe un datagrama y lo persiste directamente en PostgreSQL.
- `ami-distributed-api`: publica datagramas en RabbitMQ con confirmación del broker.
- `ami-distributed-worker`: consume mensajes y los persiste en PostgreSQL; publica cambios críticos en `ami.state.changes` antes de confirmar el mensaje.
- `ami-distributed-analytics-dispatcher` publica los trabajos confirmados desde la outbox y `ami-distributed-analytics-scheduler` divide cada análisis anual en doce tareas mensuales; los workers las procesan fuera de la petición HTTP.
- `ami-admin-security` autentica usuarios y mantiene asignaciones de zonas; `ami-api-proxy` aplica cuotas, filtra por zona y expone versiones `/v1` y `/v2`.
- PostgreSQL de series de tiempo conserva las lecturas históricas y en vivo; PostgreSQL relacional conserva catálogos, referencias, alarmas, usuarios y estado operativo.
- RabbitMQ usa colas durables para telemetría normal, crítica y cambios de estado, publicaciones confirmadas y colas de mensajes fallidos. Compose reinicia procesos de aplicación que terminan inesperadamente; los mensajes sin ACK vuelven a entregarse al worker.
- Los eventos configurados como críticos se guardan además en `ami_alertas` de PostgreSQL relacional, con deduplicación por `event_id`; las lecturas se conservan en la base de series de tiempo. Si una base no está disponible, el worker reintenta antes de confirmar el mensaje.
- `ami-monitoring` consume cambios críticos de forma durable, actualiza `ami_estado_actual`, sirve la vista geográfica del portal y notifica por WebSocket a los operadores autorizados para la zona.
- `GET /dashboard` muestra actividad reciente por zona y transformador, junto con alarmas abiertas y reconocidas; actualiza al recibir eventos por WebSocket y mantiene una consulta periódica de respaldo.

Ambos caminos implementan el mismo contrato R12. El esquema histórico usa los encabezados reales de los CSV del curso, con particiones mensuales para 2025. No copiar el dataset de 45 GB a este repositorio ni a los computadores personales.

## Requisitos locales

- Docker Compose
- Python 3.12 o superior si se ejecuta la aplicación fuera de Docker

## Levantar la base

```powershell
Copy-Item .env.example .env
docker compose up --build -d
```

Endpoints:

- Monolito: <http://localhost:8000/docs>
- API distribuida: <http://localhost:8001/docs>
- API Proxy: <http://localhost:8002/docs> (portal autenticado: <http://localhost:8002/dashboard>)
- Consola RabbitMQ: <http://localhost:15672> (usuario y clave definidos en `.env`)
- PostgreSQL: `localhost:55432`
- PostgreSQL relacional: `localhost:55433`

Ejemplo de datagrama:

```json
{
  "meter_id": "SM-001",
  "transformer_id": "T-101",
  "timestamp": "2026-01-15T10:30:00",
  "voltage_rms": 120.5,
  "active_power": 840.2,
  "cumulative_kwh": 12345.678,
  "event_code": "NORMAL"
}
```

Enviar a `POST /telemetry` en cualquiera de las APIs. En la distribuida, un `202 Accepted` significa que RabbitMQ confirmó la publicación; la escritura en PostgreSQL ocurre después en el worker.

## Simulador de medidores

El simulador consulta los catálogos `medidores` y `transformadores` para usar identificadores reales. El modo `--device-type all` genera concurrentemente lecturas de medidores inteligentes, macromedidores y reportes de terminales de campo; los terminales quedan asociados a un medidor y transformador reales y pueden emitir `VOLTAGE_SAG`, `OVERLOAD`, `LAST_GASP`, `TAMPER` o `FRAUD` según `--event-rate`. Los modos `smart`, `macro` y `terminal` permiten aislar cada tipo. El generador permite limitar tasa, concurrencia y número de mensajes, y reporta latencia media/p95, throughput, tasa de éxito y distribución por tipo de dispositivo. También espera la persistencia hasta el límite `--persistence-wait-seconds` (60 por defecto) y distingue mensajes aceptados por HTTP de filas que llegaron a PostgreSQL. En modos `all` y `terminal`, los eventos de terminal se conservan en el outbox SQLite local con permisos restringidos y se reintentan con el mismo `event_id` ante fallos temporales. Al reconectarse, ejecuta `--drain-spool-only` con el simulador terminal para reenviar pendientes sin generar mensajes nuevos.

```bash
python simulador-ami/simulador_medidores.py \
  --url http://localhost:8000/telemetry --messages 10000 --rate 100 --concurrency 50
```

Para comparar, repetir la misma configuración contra `http://localhost:8001/telemetry` con la misma semilla, tasa, concurrencia y cantidad. Para simular reportes de terminales de campo, usar `--device-type terminal`; esos reportes mantienen el contrato R12 y vinculan el evento con un medidor y transformador del catálogo.

```bash
python simulador-ami/simulador_terminal.py \
  --url http://localhost:8001/telemetry --messages 1000 --rate 20 --concurrency 10
python simulador-ami/simulador_terminal.py \
  --url http://localhost:8001/telemetry --drain-spool-only
```

En `205m05`, `python3 simulador-ami/comparar_implementaciones.py` ejecuta tres repeticiones por implementación con la misma semilla y parámetros, alterna el orden, mide CPU y memoria de los contenedores de cada ruta (incluido el servicio de monitoreo distribuido) y guarda un JSON nuevo en `ami_validation/`. Ajusta la carga para el protocolo acordado y ejecuta la comparación dentro de `screen`; no la combines con el balance anual histórico. La prueba envía a los endpoints de ingesta directamente, por lo que mide el procesamiento y la persistencia sin incluir latencia de autenticación del Proxy. Los resultados son mediciones del entorno compartido, no cifras universales.

Después de completar una comparación, genera un SVG con barras para throughput, latencias, tasas de éxito/persistencia y recursos usando:

```bash
python3 simulador-ami/comparar_graficas.py ami_validation/ingestion_comparison_<timestamp>.json
python3 simulador-ami/comparar_graficas.py ami_validation/annual_balance_comparison_<timestamp>.json
```

El SVG queda junto al JSON con el mismo nombre. Es vectorial y se puede insertar directamente en el informe; cada métrica usa su propia escala y muestra valores para ambas implementaciones.

Para los escenarios de carga E1/E2/E3, ejecuta el comparador con la misma cantidad, semilla y concurrencia, cambiando solo la tasa (ejemplos del protocolo: 100, 1.000 y 10.000 mensajes/s). Para E4, el ensayo siguiente mata intencionalmente el proceso principal del monolito o un worker distribuido, mide su reinicio y confirma persistencia:

```bash
python3 simulador-ami/probar_fallo_nodo.py --target distributed --messages 10000 --rate 100 --failure-delay-seconds 5
python3 simulador-ami/probar_fallo_nodo.py --target monolith --messages 10000 --rate 100 --failure-delay-seconds 5
```

Ejecuta E4 solo en una ventana acordada para pruebas: interrumpe brevemente el servicio seleccionado y deja mensajes de simulación en las bases. El script guarda resultados JSON en `ami_validation/`; usa los valores de success rate y persistencia para el escenario E4 del informe.

## Clasificación y consulta de alertas

`ami_event_catalog` vive en PostgreSQL relacional y define qué `event_code` es crítico, su severidad y si está habilitado. La aplicación actualiza su caché cada cinco segundos. Para habilitar o deshabilitar códigos, editar la tabla en PostgreSQL; por ejemplo:

```sql
INSERT INTO ami_event_catalog (event_code, description, severity, is_critical, enabled)
VALUES ('VOLTAGE_SAG', 'Caída de tensión', 'CRITICAL', TRUE, TRUE)
ON CONFLICT (event_code) DO UPDATE SET
    description = EXCLUDED.description,
    severity = EXCLUDED.severity,
    is_critical = EXCLUDED.is_critical,
    enabled = EXCLUDED.enabled,
    updated_at = CURRENT_TIMESTAMP;
```

Los datagramas críticos se envían por `ami.telemetry.critical`; los demás van por `ami.telemetry`. Cada cola tiene su propia DLQ. El worker persiste la lectura y su alarma en una transacción. Consultar alertas recientes con `GET /alerts?status=OPEN&limit=100` en cualquiera de las APIs. Desde la API pública, `PATCH /v1/alerts/{event_id}` permite las transiciones `OPEN → ACKNOWLEDGED → CLOSED` a usuarios `admin` y `operator`; operadores solo pueden actuar sobre transformadores de sus zonas. La base guarda actor y fecha de reconocimiento/cierre. Las alarmas cerradas se conservan para auditoría.

## Acceso, autenticación y API Proxy

El consumidor externo usa el API Proxy en `/v1` o `/v2`; no consulta PostgreSQL ni llama a los servicios internos directamente. `ami-admin-security` autentica con contraseñas PBKDF2 y tokens Bearer firmados con HS256. El Proxy valida los tokens contra el servicio de seguridad en cada petición, aplica una cuota por usuario y limita el monitoreo/las alertas a las zonas asignadas. Solo `admin` puede ejecutar balances históricos o crear usuarios. El canal `/v1/monitoring/ws` recibe el token en su primer mensaje y el Proxy conserva la conexión con el gateway interno, que vuelve a validar permisos periódicamente y filtra cada evento por zona.

Antes de levantar Compose, reemplaza `JWT_SECRET` e `INTERNAL_SERVICE_TOKEN` en `.env` por dos valores aleatorios independientes de al menos 32 bytes (por ejemplo, dos salidas distintas de `openssl rand -hex 32`). No compartas `.env`. En `205m05`, aplica la migración `008_ami_users.sql` en `ami_relational`; luego, con el contenedor `ami_admin_security` activo, crea el primer administrador desde una sesión interactiva:

Si el `.env` ya contiene las URLs de las bases y las credenciales de RabbitMQ, este bloque agrega o reemplaza únicamente los dos secretos faltantes; conserva el resto del archivo, no imprime las claves y restringe sus permisos:

```bash
umask 077
python3 - <<'PY'
from pathlib import Path
import secrets

path = Path('.env')
if not path.is_file():
    raise SystemExit('Falta .env; configura primero las URLs y credenciales del servidor.')

secret_names = {'JWT_SECRET', 'INTERNAL_SERVICE_TOKEN'}
lines = path.read_text(encoding='utf-8').splitlines()
seen = set()
updated = []
for line in lines:
    if '=' not in line or line.lstrip().startswith('#'):
        updated.append(line)
        continue
    name, value = line.split('=', 1)
    name = name.strip()
    if name in secret_names:
        seen.add(name)
        if len(value.strip()) < 32 or value.strip().startswith('replace_'):
            value = secrets.token_hex(32)
        line = f'{name}={value}'
    updated.append(line)

for name in sorted(secret_names - seen):
    updated.append(f'{name}={secrets.token_hex(32)}')

path.write_text('\n'.join(updated) + '\n', encoding='utf-8')
path.chmod(0o600)
print('JWT_SECRET e INTERNAL_SERVICE_TOKEN configurados; valores ocultos.')
PY
```

```bash
docker exec -it ami_admin_security python -m app.provision_user --username admin --role admin
```

La contraseña se pide sin eco en la terminal. Crea operadores con zonas asignadas de la misma forma, por ejemplo `--role operator --zones Norte,Centro`. El portal autenticado está en `/dashboard` del Proxy. Las rutas externas incluyen `POST /v1/auth/token`, `POST /v1/admin/users`, `GET /v1/monitoring/overview`, `GET /v1/alerts`, `WS /v1/monitoring/ws` y las rutas de análisis histórico. Las asignaciones de zona se verifican desde la base relacional.

## Balance mensual histórico

La línea base monolítica atiende el año de forma síncrona con `GET /analytics/monthly-balance`. La implementación distribuida integra `potencia_activa_kw` en intervalos de 30 segundos, identifica el macromedidor con `transformadores.macromedidor_id`, suma los medidores asociados y compara las cifras publicadas con la referencia usando una tolerancia de 0.01. Su ruta refinada acepta `POST /analytics/monthly-balance/jobs` y devuelve un identificador; consultar `GET /analytics/monthly-balance/jobs/{job_id}` para ver progreso y resultados. La solicitud y su mensaje pendiente se guardan juntos en PostgreSQL relacional mediante outbox; el dispatcher la publica en RabbitMQ, el scheduler encola doce tareas (una por mes) y los workers consultan las particiones mensuales. `GET /analytics/monthly-balance` queda disponible para validación sincrónica.

La clasificación de pérdidas marca un transformador o circuito cuando su porcentaje mensual es igual o superior a `CRITICAL_LOSS_PERCENT` (10 % por defecto) durante `CRITICAL_PERSISTENCE_MONTHS` meses consecutivos (3 por defecto). Son umbrales propuestos para el prototipo y configurables por ambiente; no representan un límite regulatorio. La comparación usa el porcentaje publicado a dos decimales. Las respuestas del balance exponen `supera_umbral_mensual`, `meses_consecutivos_sobre_umbral` y `es_critico_continuo` por transformador, además de `circuit_results`, `critical_transformers`, `critical_circuits` y los parámetros aplicados. La secuencia se reinicia si falta un mes o si el porcentaje cae bajo el umbral.

Se pueden ejecutar workers analíticos adicionales para procesar meses en paralelo; por ejemplo, `docker compose -f compose.205m05.yaml up --build -d --scale ami_distributed_analytics_worker=2`. La duración total debe medirse en la máquina compartida antes de decidir cuántos workers convienen, porque los doce trabajos compiten por el mismo disco.

Para probar el flujo asíncrono completo, con migración `006` aplicada y el scheduler/workers activos, ejecutar dentro de una sesión `screen` nueva:

```bash
docker exec ami_distributed_api python -m app.smoke_analytics_job
```

Esta verificación sí recorre el año histórico completo, crea un trabajo y doce tareas mensuales, y espera hasta una hora por el resultado. No la ejecutes simultáneamente con el balance monolítico ni con otra carga anual.

Para comparar tiempo y recursos del balance anual entre implementaciones, ejecutar `python3 simulador-ami/comparar_analitica.py` en `screen`, con los dos servicios publicados en `18000`/`18001`, Docker accesible y sin otro análisis anual activo. El script mide tiempo de pared, tiempo reportado por cada implementación, filas y coincidencias con las 960 referencias, además de CPU y memoria de los contenedores involucrados. Guarda cada corrida en un JSON nuevo en `ami_validation/`; `--repetitions 2` o más alterna el orden de ejecución. El cálculo distribuido crea metadatos y resultados del trabajo en la base relacional, pero solo consulta la tabla histórica: no modifica `lecturas` ni recarga el CSV.

En el Compose local, los esquemas se crean al inicializar volúmenes vacíos; las migraciones 009 y 011 se montan en PostgreSQL relacional. La 010 solo completa columnas de auditoría en la tabla legada de la base de series de tiempo para poder copiar alarmas anteriores. Si ya tienes volúmenes locales inicializados, aplica una vez:

```bash
docker exec -i ami_relational psql -U ami_user -d ami_core -v ON_ERROR_STOP=1 < infra/postgres/migrations/009_ami_estado_actual.sql
docker exec -i ami_postgres psql -U ami_user -d amidb -v ON_ERROR_STOP=1 < infra/postgres/migrations/010_ami_alert_lifecycle.sql
docker exec -i ami_relational psql -U ami_user -d ami_core -v ON_ERROR_STOP=1 < infra/postgres/migrations/011_ami_alertas_relational.sql
```

La migración y el programa de copia preservan la tabla legada; no borran ni modifican las lecturas históricas. Después de levantar o reconstruir el servicio, ejecuta `docker exec ami_monolith python -m app.migrate_alertas`. La copia se puede repetir: conserva el origen y omite `event_id` que ya existan en el destino. Para usar la base histórica desde la aplicación, configura `TIMESERIES_DATABASE_URL` con esa conexión y `RELATIONAL_DATABASE_URL` con la instancia relacional.

### Ejecutar la aplicación en `205m05` usando las bases existentes

No uses el Compose local completo en `205m05`: `ami_pg` ya ocupa el puerto `55432`. El archivo `compose.205m05.yaml` levanta RabbitMQ y las aplicaciones, y reutiliza los contenedores `ami_pg` y `ami_relational` mediante la red `ami_relational_setup_default`.

En el `.env` del servidor, define `TIMESERIES_DATABASE_URL` con el usuario y la clave actuales de `ami_pg`, usando el host `ami_pg` y la base `amidb`. Define `RELATIONAL_DATABASE_URL` con el usuario y la clave de `ami_relational`, usando el host `ami_relational` y la base `ami_core`. Configura también `RABBITMQ_PASSWORD` con una clave propia. Si las claves tienen caracteres reservados para URL, codifícalos antes de incluirlos en las URL.

Como `ami_pg` ya tenía un volumen inicializado, Docker no ejecutó automáticamente el esquema de telemetría en vivo. Después de actualizar el repositorio, aplica la migración aditiva una vez:

```bash
docker exec -i ami_pg psql -U postgres -d amidb -v ON_ERROR_STOP=1 \
  < infra/postgres/migrations/003_ami_lecturas.sql
docker exec ami_pg psql -U postgres -d amidb -Atc \
  "SELECT to_regclass('public.ami_lecturas');"
```

Debe imprimir `ami_lecturas`. La migración solo crea esa tabla y sus índices; no modifica las lecturas históricas.

Aplica también el catálogo de eventos y la tabla de alertas en la base relacional. La tabla de la base de series de tiempo se conserva como origen legado para la copia idempotente:

```bash
docker exec -i ami_relational psql -U ami_user -d ami_core -v ON_ERROR_STOP=1 \
  < infra/postgres/migrations/004_event_catalog.sql
docker exec -i ami_relational psql -U ami_user -d ami_core -v ON_ERROR_STOP=1 \
  < infra/postgres/migrations/006_analytics_jobs.sql
docker exec -i ami_pg psql -U postgres -d amidb -v ON_ERROR_STOP=1 \
  < infra/postgres/migrations/007_ami_lecturas_recent_index.sql
docker exec -i ami_relational psql -U ami_user -d ami_core -v ON_ERROR_STOP=1 \
  < infra/postgres/migrations/008_ami_users.sql
docker exec -i ami_relational psql -U ami_user -d ami_core -v ON_ERROR_STOP=1 \
  < infra/postgres/migrations/009_ami_estado_actual.sql
docker exec -i ami_relational psql -U ami_user -d ami_core -v ON_ERROR_STOP=1 \
  < infra/postgres/migrations/011_ami_alertas_relational.sql
```

Desde la carpeta del repositorio ejecuta:

```bash
docker inspect ami_pg --format '{{json .NetworkSettings.Networks}}' | grep -q 'ami_relational_setup_default' \
  || docker network connect ami_relational_setup_default ami_pg
docker compose -f compose.205m05.yaml up --build -d
docker compose -f compose.205m05.yaml ps
```

Cuando el nuevo `ami_monolith` esté activo, copia idempotentemente las alarmas anteriores sin borrar la tabla legada:

```bash
docker exec ami_monolith python -m app.migrate_alertas
```

Los servicios de línea base y distribuido para diagnóstico se publican solo en localhost del servidor, en `18000` y `18001`; el API Proxy y el portal se publican en `18002`. No se exponen a otras máquinas. El archivo `.env` no se debe compartir ni subir al repositorio.

La ingesta distribuida permite usar varios procesos Uvicorn con `DISTRIBUTED_API_WORKERS` (por defecto `1`), y los consumidores de telemetría se pueden escalar como réplicas Compose. En `205m05`, por ejemplo, define un número prudente de procesos en `.env` y levanta dos consumidores:

```bash
docker compose -f compose.205m05.yaml up --build -d --scale ami_distributed_worker=2
```

Los procesos y réplicas consumen CPU y memoria adicionales; aumenta la concurrencia gradualmente y vuelve a medir. El servicio HTTP sigue publicado por una sola instancia de contenedor, atendida por los procesos Uvicorn configurados.

Después de aplicar la migración y levantar las aplicaciones, comprueba ambos flujos y la deduplicación con:

```bash
docker exec ami_monolith python -m app.smoke_ingestion
```

El smoke test crea cuatro filas `SMOKE_TEST`/`VOLTAGE_SAG` en `ami_lecturas` y dos filas críticas en `ami_alertas` relacional, comprueba ambas colas y repite cada `event_id` para verificar idempotencia. Deja las filas como evidencia; no las elimina.

Para verificar Observer por WebSocket y el ciclo de vida de alertas, con las migraciones 009 y 011 aplicadas y el servicio `ami_monitoring` saludable, ejecuta:

```bash
docker exec ami_monitoring python -m app.smoke_observer
```

El smoke test envía un evento crítico distribuido para un medidor real, recibe el cambio por el WebSocket interno, comprueba que `ami_estado_actual` lo guardó una sola vez y recorre `OPEN → ACKNOWLEDGED → CLOSED`. Deja una lectura, una alerta cerrada con su auditoría y un evento de estado de prueba; no los elimina. El portal usa el canal autenticado del Proxy y solo muestra eventos de las zonas asignadas al operador.

## Próximos pasos

1. Aplicar las migraciones 011 y de estado, reconstruir, copiar las alarmas legadas y ejecutar los smoke tests de ingesta, Observer y ciclo de vida.
2. Ejecutar E1–E4 bajo condiciones acordadas y guardar JSON/SVG; luego comparar el job anual con el monolito.
3. Ajustar despliegue y límites de workers con los resultados medidos en 205m05.

La configuración actual es una base de prototipo para experimentar, no un despliegue de producción. Los valores de `.env.example` son locales y deben cambiarse para cualquier entorno compartido.
