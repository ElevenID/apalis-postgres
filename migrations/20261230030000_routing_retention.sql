ALTER TABLE apalis.jobs ADD COLUMN partition_key TEXT,
    ADD COLUMN order_key TEXT,
    ADD COLUMN expires_at TIMESTAMPTZ,
    ADD COLUMN expired_payload BYTEA;
CREATE INDEX idx_jobs_partition_due ON apalis.jobs(job_type, partition_key, priority DESC, order_key COLLATE "C", run_at, id)
    WHERE status IN ('Pending', 'Failed');
CREATE INDEX idx_jobs_payload_expiry ON apalis.jobs(job_type, expires_at, id)
    WHERE expires_at IS NOT NULL AND status NOT IN ('Done', 'Killed');

CREATE FUNCTION apalis.get_jobs(
    worker_id TEXT, v_job_type TEXT, v_job_count INTEGER, lease_ms BIGINT, v_partition TEXT
)
RETURNS SETOF apalis.jobs LANGUAGE sql VOLATILE AS $$
    WITH candidates AS (
        SELECT id FROM apalis.jobs
        WHERE status IN ('Pending', 'Failed') AND attempts < max_attempts
          AND run_at <= statement_timestamp()
          AND (expires_at IS NULL OR expires_at > statement_timestamp())
          AND job_type = v_job_type
          AND (v_partition IS NULL OR partition_key = v_partition)
        ORDER BY priority DESC, order_key COLLATE "C" ASC NULLS LAST, run_at ASC, id ASC
        LIMIT v_job_count FOR UPDATE SKIP LOCKED
    ), claimed AS (
        UPDATE apalis.jobs j SET status = 'Queued', lock_by = worker_id,
            lock_at = statement_timestamp(), claim_token = gen_random_uuid()::text,
            claim_expires_at = statement_timestamp()
                + make_interval(secs => lease_ms::double precision / 1000)
        FROM candidates WHERE j.id = candidates.id
        RETURNING j.*
    )
    SELECT * FROM claimed ORDER BY priority DESC, order_key COLLATE "C" ASC NULLS LAST, run_at ASC, id ASC;
$$;
CREATE OR REPLACE FUNCTION apalis.get_jobs(worker_id TEXT, v_job_type TEXT, v_job_count INTEGER, lease_ms BIGINT)
RETURNS SETOF apalis.jobs LANGUAGE sql VOLATILE AS $$
    SELECT * FROM apalis.get_jobs(worker_id, v_job_type, v_job_count, lease_ms, NULL::TEXT);
$$;
