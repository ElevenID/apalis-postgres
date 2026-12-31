-- Optional absolute claim deadlines, independent of worker heartbeat.
ALTER TABLE apalis.jobs ADD COLUMN claim_expires_at TIMESTAMPTZ;
CREATE INDEX idx_jobs_claim_expiry ON apalis.jobs(job_type, claim_expires_at, id)
    WHERE claim_expires_at IS NOT NULL AND status IN ('Queued', 'Running');

CREATE FUNCTION apalis.get_jobs(
    worker_id TEXT, v_job_type TEXT, v_job_count INTEGER, lease_ms BIGINT
)
RETURNS SETOF apalis.jobs LANGUAGE sql VOLATILE AS $$
    WITH candidates AS (
        SELECT id FROM apalis.jobs
        WHERE status IN ('Pending', 'Failed')
          AND attempts < max_attempts
          AND run_at <= statement_timestamp()
          AND job_type = v_job_type
        ORDER BY priority DESC, run_at ASC, id ASC
        LIMIT v_job_count FOR UPDATE SKIP LOCKED
    ), claimed AS (
        UPDATE apalis.jobs j SET
            status = 'Queued',
            lock_by = worker_id,
            lock_at = statement_timestamp(),
            claim_token = gen_random_uuid()::text,
            claim_expires_at = statement_timestamp()
                + make_interval(secs => lease_ms::double precision / 1000)
        FROM candidates WHERE j.id = candidates.id
        RETURNING j.*
    )
    SELECT * FROM claimed ORDER BY priority DESC, run_at ASC, id ASC;
$$;

CREATE OR REPLACE FUNCTION apalis.get_jobs(
    worker_id TEXT, v_job_type TEXT, v_job_count INTEGER DEFAULT 5
)
RETURNS SETOF apalis.jobs LANGUAGE sql VOLATILE AS $$
    SELECT * FROM apalis.get_jobs(worker_id, v_job_type, v_job_count, NULL::BIGINT);
$$;
