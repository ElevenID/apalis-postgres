-- Optional global key, separate from existing per-queue idempotency.
ALTER TABLE apalis.jobs ADD COLUMN global_idempotency_key TEXT;
CREATE UNIQUE INDEX idx_jobs_global_idempotency_key
    ON apalis.jobs(global_idempotency_key) WHERE global_idempotency_key IS NOT NULL;
