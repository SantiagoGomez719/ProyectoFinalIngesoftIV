BEGIN;

CREATE TABLE IF NOT EXISTS ami_alertas (
    event_id UUID PRIMARY KEY,
    meter_id TEXT NOT NULL,
    transformer_id TEXT NOT NULL,
    ts TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    event_code TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('WARNING', 'CRITICAL')),
    status TEXT NOT NULL DEFAULT 'OPEN'
        CHECK (status IN ('OPEN', 'ACKNOWLEDGED', 'CLOSED')),
    created_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

ALTER TABLE ami_alertas
    ADD COLUMN IF NOT EXISTS acknowledged_by TEXT,
    ADD COLUMN IF NOT EXISTS acknowledged_at TIMESTAMP WITHOUT TIME ZONE,
    ADD COLUMN IF NOT EXISTS closed_by TEXT,
    ADD COLUMN IF NOT EXISTS closed_at TIMESTAMP WITHOUT TIME ZONE;

CREATE INDEX IF NOT EXISTS ami_alertas_status_ts_idx
    ON ami_alertas (status, ts DESC);
CREATE INDEX IF NOT EXISTS ami_alertas_transformer_ts_idx
    ON ami_alertas (transformer_id, ts DESC);

COMMIT;
