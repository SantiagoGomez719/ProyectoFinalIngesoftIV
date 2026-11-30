BEGIN;

CREATE TABLE IF NOT EXISTS ami_estado_eventos (
    event_id UUID PRIMARY KEY,
    transformer_id TEXT NOT NULL,
    meter_id TEXT NOT NULL,
    ts TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    event_code TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('WARNING', 'CRITICAL')),
    voltage_rms DOUBLE PRECISION,
    active_power DOUBLE PRECISION,
    cumulative_kwh DOUBLE PRECISION,
    created_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS ami_estado_eventos_transformer_ts_idx
    ON ami_estado_eventos (transformer_id, ts DESC);

CREATE TABLE IF NOT EXISTS ami_estado_actual (
    transformer_id TEXT PRIMARY KEY REFERENCES transformadores (transformer_id),
    circuit_id TEXT NOT NULL REFERENCES circuitos (circuit_id),
    last_event_id UUID NOT NULL REFERENCES ami_estado_eventos (event_id),
    meter_id TEXT NOT NULL,
    ts TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    voltage_rms DOUBLE PRECISION,
    active_power DOUBLE PRECISION,
    cumulative_kwh DOUBLE PRECISION,
    event_code TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('WARNING', 'CRITICAL')),
    updated_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS ami_estado_actual_circuit_idx
    ON ami_estado_actual (circuit_id, ts DESC);

COMMIT;
