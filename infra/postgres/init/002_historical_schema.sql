-- Esquema alineado con los encabezados reales de los CSV del curso.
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

-- La columna listada en COPY coincide, en orden, con el CSV de telemetría.
CREATE TABLE IF NOT EXISTS lecturas (
    meter_id TEXT NOT NULL,
    transformer_id TEXT NOT NULL,
    ts TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    voltaje_rms REAL,
    potencia_activa_kw REAL,
    energia_acumulada_kwh DOUBLE PRECISION,
    codigo_evento TEXT
) PARTITION BY RANGE (ts);

DO $$
DECLARE
    month_start DATE;
BEGIN
    FOR month_start IN
        SELECT generate_series(DATE '2025-01-01', DATE '2025-12-01', INTERVAL '1 month')::DATE
    LOOP
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS lecturas_%s PARTITION OF lecturas FOR VALUES FROM (%L) TO (%L)',
            to_char(month_start, 'YYYY_MM'),
            month_start,
            (month_start + INTERVAL '1 month')::DATE
        );
    END LOOP;
END;
$$;

CREATE TABLE IF NOT EXISTS lecturas_default PARTITION OF lecturas DEFAULT;
