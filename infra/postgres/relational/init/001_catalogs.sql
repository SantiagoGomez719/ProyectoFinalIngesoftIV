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
