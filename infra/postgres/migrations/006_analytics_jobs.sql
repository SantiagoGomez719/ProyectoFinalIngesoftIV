BEGIN;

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

COMMIT;
