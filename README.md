# Smart Grid AMI - Proyecto Final

Base de trabajo para el proyecto integrador de Ingeniería de Software IV.

## Alcance de esta base

- `ami-monolith`: recibe un datagrama y lo persiste directamente en PostgreSQL.
- `ami-distributed-api`: publica datagramas en RabbitMQ con confirmación del broker.
- `ami-distributed-worker`: consume mensajes y los persiste en PostgreSQL; confirma el mensaje solo después de guardar.
- PostgreSQL de telemetría conserva las lecturas históricas y en vivo; una segunda instancia relacional conserva catálogos y referencia.
- RabbitMQ usa colas durables para telemetría normal y crítica, publicaciones confirmadas y colas de mensajes fallidos.
- Los eventos configurados como críticos se guardan además en `ami_alertas`, con deduplicación por `event_id`.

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

El simulador consulta los catálogos `medidores` y `transformadores` para usar identificadores reales. Genera telemetría normal y eventos `VOLTAGE_SAG`, `OVERLOAD`, `LAST_GASP`, `TAMPER` y `FRAUD`; permite limitar tasa, concurrencia y número de mensajes y reporta latencia media/p95, throughput y tasa de éxito.

```bash
python simulador-ami/simulador_medidores.py \
  --url http://localhost:8000/telemetry --messages 10000 --rate 100 --concurrency 50
```

Para comparar, repetir la misma configuración contra `http://localhost:8001/telemetry` con la misma semilla, tasa, concurrencia y cantidad. El simulador de terminal de campo aún falta.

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

Los datagramas críticos se envían por `ami.telemetry.critical`; los demás van por `ami.telemetry`. Cada cola tiene su propia DLQ. El worker persiste la lectura y su alarma en una transacción. Consultar alertas recientes con `GET /alerts?status=OPEN&limit=100` en cualquiera de las APIs.

## Balance mensual histórico

Después de cargar `lecturas`, `transformadores`, `medidores` y `balance_referencia`, consultar `GET /analytics/monthly-balance` en ambos servicios. La operación integra `potencia_activa_kw` en intervalos de 30 segundos, identifica el macromedidor usando `transformadores.macromedidor_id`, suma los medidores inteligentes asociados y compara las cifras publicadas con la referencia docente usando una tolerancia de 0.01.

La consulta anual agrega la tabla histórica en la base de telemetría y cruza el resumen con los catálogos y la referencia de la base relacional. Así no se trasladan las 757 millones de lecturas: solo se intercambia el agregado mensual por dispositivo. La operación puede tardar al recorrer el año completo. El procesamiento analítico paralelo del diseño distribuido y la regla de clasificación de pérdidas requieren refinamiento antes de presentar resultados experimentales finales.

En el Compose local, los esquemas se crean al inicializar volúmenes vacíos. El volumen relacional necesita recibir los CSV pequeños de catálogos y referencia antes de usar el simulador o validar el balance. La base histórica ya cargada en `205m05` no se modifica ni se vuelve a cargar con este cambio; para usarla desde la aplicación, configura `TIMESERIES_DATABASE_URL` con esa conexión y `RELATIONAL_DATABASE_URL` con la instancia relacional donde estén los catálogos.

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

Aplica también el catálogo de eventos en la base relacional y la tabla de alertas en la base de telemetría:

```bash
docker exec -i ami_relational psql -U ami_user -d ami_core -v ON_ERROR_STOP=1 \
  < infra/postgres/migrations/004_event_catalog.sql
docker exec -i ami_pg psql -U postgres -d amidb -v ON_ERROR_STOP=1 \
  < infra/postgres/migrations/005_ami_alertas.sql
```

Desde la carpeta del repositorio ejecuta:

```bash
docker network connect ami_relational_setup_default ami_pg
docker compose -f compose.205m05.yaml up --build -d
docker compose -f compose.205m05.yaml ps
```

Los servicios web se publican solo en localhost del servidor, en los puertos `18000` y `18001`. El archivo `.env` no se debe compartir ni subir al repositorio.

Después de aplicar la migración y levantar las aplicaciones, comprueba ambos flujos y la deduplicación con:

```bash
docker exec ami_monolith python -m app.smoke_ingestion
```

El smoke test crea cuatro filas `SMOKE_TEST`/`VOLTAGE_SAG` en `ami_lecturas` y dos filas críticas en `ami_alertas`, comprueba ambas colas y repite cada `event_id` para verificar idempotencia. Deja las filas como evidencia; no las elimina.

## Próximos pasos

1. Probar la conexión de las aplicaciones a ambas bases y consultar el balance desde las dos APIs.
2. Revisar las filas que no coincidan con la referencia, usando la base histórica existente en `205m05`.
3. Añadir el simulador de terminal de campo y refinar el análisis distribuido.
4. Definir el plan reproducible de comparación monolito/distribuido y reflejar la topología acordada en el deployment UML.

La configuración actual es una base de prototipo para experimentar, no un despliegue de producción. Los valores de `.env.example` son locales y deben cambiarse para cualquier entorno compartido.
