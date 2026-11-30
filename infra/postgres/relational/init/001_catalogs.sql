CREATE TABLE IF NOT EXISTS circuitos (
    circuit_id TEXT PRIMARY KEY,
    nombre TEXT NOT NULL,
    subestacion_id TEXT,
    zona TEXT,
    tension_nominal_kv REAL
);

CREATE TABLE IF NOT EXISTS transformadores (
    transformer_id TEXT PRIMARY KEY,
    circuit_id TEXT NOT NULL REFERENCES circuitos (circuit_id),
    macromedidor_id TEXT NOT NULL,
    capacidad_kva REAL,
    latitud DOUBLE PRECISION,
    longitud DOUBLE PRECISION,
    barrio TEXT
);

CREATE TABLE IF NOT EXISTS medidores (
    meter_id TEXT PRIMARY KEY,
    transformer_id TEXT NOT NULL REFERENCES transformadores (transformer_id),
    tipo_usuario TEXT,
    latitud DOUBLE PRECISION,
    longitud DOUBLE PRECISION,
    estrato INTEGER
);

CREATE TABLE IF NOT EXISTS eventos_cuadrillas (
    id_reporte TEXT PRIMARY KEY,
    fecha_hora TIMESTAMP WITHOUT TIME ZONE,
    tecnico_id TEXT,
    transformer_id TEXT,
    meter_id TEXT,
    tipo_evento TEXT,
    prioridad TEXT,
    estado_atencion TEXT
);

CREATE TABLE IF NOT EXISTS balance_referencia (
    mes INTEGER NOT NULL,
    nombre_mes TEXT,
    circuit_id TEXT NOT NULL,
    transformer_id TEXT NOT NULL,
    energia_inyectada_kwh NUMERIC,
    energia_registrada_medidores_kwh NUMERIC,
    perdidas_totales_kwh NUMERIC,
    porcentaje_perdidas NUMERIC,
    clasificacion_analitica TEXT,
    PRIMARY KEY (mes, transformer_id)
);

CREATE TABLE IF NOT EXISTS ami_event_catalog (
    event_code TEXT PRIMARY KEY,
    description TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('INFO', 'WARNING', 'CRITICAL')),
    is_critical BOOLEAN NOT NULL DEFAULT FALSE,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (NOT is_critical OR severity IN ('WARNING', 'CRITICAL'))
);

INSERT INTO ami_event_catalog (event_code, description, severity, is_critical)
VALUES
    ('NORMAL', 'Lectura sin condición de alarma', 'INFO', FALSE),
    ('VOLTAGE_SAG', 'Caída de tensión', 'CRITICAL', TRUE),
    ('OVERLOAD', 'Sobrecarga', 'CRITICAL', TRUE),
    ('LAST_GASP', 'Pérdida de alimentación reportada por el medidor', 'CRITICAL', TRUE),
    ('TAMPER', 'Posible manipulación del medidor', 'CRITICAL', TRUE),
    ('FRAUD', 'Posible fraude energético', 'CRITICAL', TRUE),
    ('SMOKE_TEST', 'Mensaje de prueba de ingesta', 'INFO', FALSE)
ON CONFLICT (event_code) DO NOTHING;

CREATE TABLE IF NOT EXISTS ami_analytics_jobs (
    job_id UUID PRIMARY KEY,
    implementation TEXT NOT NULL CHECK (implementation = 'distributed'),
    status TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'QUEUED', 'RUNNING', 'COMPLETED', 'FAILED')),
    months_total SMALLINT NOT NULL CHECK (months_total BETWEEN 1 AND 12),
    months_completed SMALLINT NOT NULL DEFAULT 0,
    created_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    started_at TIMESTAMP WITHOUT TIME ZONE,
    completed_at TIMESTAMP WITHOUT TIME ZONE,
    elapsed_ms BIGINT,
    error_message TEXT,
    CHECK (months_completed <= months_total)
);

CREATE INDEX IF NOT EXISTS ami_analytics_jobs_status_created_idx
    ON ami_analytics_jobs (status, created_at DESC);
CREATE UNIQUE INDEX IF NOT EXISTS ami_analytics_one_active_job_idx
    ON ami_analytics_jobs (implementation)
    WHERE status IN ('PENDING', 'QUEUED', 'RUNNING');

CREATE TABLE IF NOT EXISTS ami_analytics_outbox (
    outbox_id UUID PRIMARY KEY,
    job_id UUID NOT NULL UNIQUE REFERENCES ami_analytics_jobs (job_id),
    payload JSONB NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    published_at TIMESTAMP WITHOUT TIME ZONE,
    last_error TEXT
);

CREATE INDEX IF NOT EXISTS ami_analytics_outbox_pending_idx
    ON ami_analytics_outbox (created_at)
    WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS ami_analytics_month_results (
    job_id UUID NOT NULL REFERENCES ami_analytics_jobs (job_id),
    month_start DATE NOT NULL,
    results JSONB NOT NULL,
    rows_returned INTEGER NOT NULL,
    reference_rows_compared INTEGER NOT NULL,
    reference_rows_matched INTEGER NOT NULL,
    elapsed_ms NUMERIC(12, 2) NOT NULL,
    created_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (job_id, month_start)
);

CREATE TABLE IF NOT EXISTS ami_users (
    user_id UUID PRIMARY KEY,
    username TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('admin', 'operator', 'external')),
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS ami_user_zone_assignments (
    username TEXT NOT NULL REFERENCES ami_users (username) ON DELETE CASCADE,
    zone TEXT NOT NULL,
    created_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (username, zone)
);

CREATE INDEX IF NOT EXISTS ami_user_zone_assignments_zone_idx
    ON ami_user_zone_assignments (zone, username);
