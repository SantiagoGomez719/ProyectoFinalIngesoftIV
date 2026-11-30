CREATE TABLE IF NOT EXISTS ami_lecturas (
    event_id UUID PRIMARY KEY,
    meter_id TEXT NOT NULL,
    transformer_id TEXT NOT NULL,
    ts TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    voltage_rms REAL,
    active_power REAL,
    cumulative_kwh DOUBLE PRECISION,
    event_code TEXT,
    implementation TEXT NOT NULL CHECK (implementation IN ('monolith', 'distributed')),
    received_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS ami_lecturas_transformer_ts_idx ON ami_lecturas (transformer_id, ts);
CREATE INDEX IF NOT EXISTS ami_lecturas_meter_ts_idx ON ami_lecturas (meter_id, ts);
CREATE INDEX IF NOT EXISTS ami_lecturas_ts_transformer_idx ON ami_lecturas (ts, transformer_id);

CREATE TABLE IF NOT EXISTS ami_alertas (
    event_id UUID PRIMARY KEY,
    meter_id TEXT NOT NULL,
    transformer_id TEXT NOT NULL,
    ts TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    event_code TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('WARNING', 'CRITICAL')),
    status TEXT NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN', 'ACKNOWLEDGED', 'CLOSED')),
    created_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS ami_alertas_status_ts_idx ON ami_alertas (status, ts DESC);
CREATE INDEX IF NOT EXISTS ami_alertas_transformer_ts_idx ON ami_alertas (transformer_id, ts DESC);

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
DECLARE month_start DATE;
BEGIN
    FOR month_start IN
        SELECT generate_series(DATE '2025-01-01', DATE '2025-12-01', INTERVAL '1 month')::DATE
    LOOP
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS lecturas_%s PARTITION OF lecturas FOR VALUES FROM (%L) TO (%L)',
            to_char(month_start, 'YYYY_MM'), month_start,
            (month_start + INTERVAL '1 month')::DATE
        );
    END LOOP;
END;
$$;

CREATE TABLE IF NOT EXISTS lecturas_default PARTITION OF lecturas DEFAULT;
