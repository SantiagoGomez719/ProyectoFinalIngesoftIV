BEGIN;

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

COMMIT;
