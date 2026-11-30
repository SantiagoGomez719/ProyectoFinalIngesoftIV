CREATE INDEX CONCURRENTLY IF NOT EXISTS ami_lecturas_ts_transformer_idx
    ON ami_lecturas (ts, transformer_id);
