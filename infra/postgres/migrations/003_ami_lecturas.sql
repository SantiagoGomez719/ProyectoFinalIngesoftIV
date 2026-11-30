BEGIN;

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

CREATE INDEX IF NOT EXISTS ami_lecturas_transformer_ts_idx
    ON ami_lecturas (transformer_id, ts);

CREATE INDEX IF NOT EXISTS ami_lecturas_meter_ts_idx
    ON ami_lecturas (meter_id, ts);

COMMIT;
