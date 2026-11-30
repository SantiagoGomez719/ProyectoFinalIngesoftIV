BEGIN;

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

COMMIT;
