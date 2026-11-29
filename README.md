# Smart Grid AMI - Proyecto Final

Base de trabajo para el proyecto integrador de Ingeniería de Software IV.

## Alcance de esta base

- `ami-monolith`: recibe un datagrama y lo persiste directamente en PostgreSQL.
- `ami-distributed-api`: publica datagramas en RabbitMQ con confirmación del broker.
- `ami-distributed-worker`: consume mensajes y los persiste en PostgreSQL; confirma el mensaje solo después de guardar.
- PostgreSQL conserva las lecturas y el identificador de mensaje permite ignorar reintentos duplicados.
- RabbitMQ usa cola durable, mensajes persistentes y una cola de mensajes fallidos.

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

El simulador consulta los catálogos `medidores` y `transformadores` para usar identificadores reales. Genera telemetría normal y eventos `VOLTAGE_SAG`, `OVERLOAD`, `LAST_GASP` y `TAMPER`; permite limitar tasa, concurrencia y número de mensajes y reporta latencia media/p95, throughput y tasa de éxito.

```bash
python simulador-ami/simulador_medidores.py \
  --url http://localhost:8000/telemetry --messages 10000 --rate 100 --concurrency 50
```

Para comparar, repetir la misma configuración contra `http://localhost:8001/telemetry`. Usar una base limpia para cada corrida y registrar las métricas. El resultado es una primera herramienta experimental; todavía falta el simulador de terminal de campo y la separación de eventos críticos en una cola propia del deployment.

## Balance mensual histórico

Después de cargar `lecturas`, `transformadores`, `medidores` y `balance_referencia`, consultar `GET /analytics/monthly-balance` en ambos servicios. La operación calcula por transformador y mes la diferencia entre el valor acumulado máximo y mínimo de cada medidor, identifica el macromedidor usando `transformadores.macromedidor_id`, suma los medidores inteligentes asociados y compara los cuatro valores calculados con la referencia docente usando una tolerancia de 0.01.

La consulta anual recorre la tabla histórica y puede tardar. Esta primera versión ejecuta la consulta SQL tanto desde el monolito como desde la API distribuida para validar resultados y obtener un tiempo inicial. El procesamiento analítico paralelo del diseño distribuido y la regla de clasificación de pérdidas requieren refinamiento antes de presentar resultados experimentales finales.

## Próximos pasos

1. Ejecutar la carga anual completa en `205m05` y conservar el total que informa `COPY`.
2. Consultar el balance desde ambas APIs y revisar las filas que no coincidan con la referencia.
3. Añadir el simulador AMI y refinar el análisis distribuido.
4. Definir el plan reproducible de comparación monolito/distribuido y reflejar la topología acordada en el deployment UML.

La configuración actual es una base de prototipo para experimentar, no un despliegue de producción. Los valores de `.env.example` son locales y deben cambiarse para cualquier entorno compartido.
