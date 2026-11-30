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
