# Smart Grid AMI - Proyecto Final

Base de trabajo para el proyecto integrador de Ingeniería de Software IV.

## Alcance de esta base

- `ami-monolith`: recibe un datagrama y lo persiste directamente en PostgreSQL.
- `ami-distributed-api`: publica datagramas en RabbitMQ con confirmación del broker.
- `ami-distributed-worker`: consume mensajes y los persiste en PostgreSQL; confirma el mensaje solo después de guardar.
- PostgreSQL conserva las lecturas y el identificador de mensaje permite ignorar reintentos duplicados.
- RabbitMQ usa cola durable, mensajes persistentes y una cola de mensajes fallidos.

Ambos caminos implementan el mismo contrato R12. El simulador, el análisis del dataset anual, las particiones mensuales y los experimentos se completarán después de inspeccionar los CSV reales en `205m05`. No copiar el dataset de 45 GB a este repositorio ni a los computadores personales.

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

## Próximos pasos

1. Verificar el acceso SSH y revisar los encabezados, relaciones y rango de fechas de los CSV en `205m05`.
2. Diseñar la carga histórica a partir del esquema real; no ejecutar una carga completa antes de validar una muestra.
3. Añadir el simulador AMI y el servicio de balance energético mensual.
4. Definir el plan reproducible de comparación monolito/distribuido y reflejar la topología acordada en el deployment UML.

La configuración actual es una base de prototipo para experimentar, no un despliegue de producción. Los valores de `.env.example` son locales y deben cambiarse para cualquier entorno compartido.
