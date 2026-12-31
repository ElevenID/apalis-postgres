WITH expired AS (
    SELECT id FROM apalis.jobs
    WHERE job_type = $1 AND status IN ('Queued', 'Running')
        AND claim_expires_at <= statement_timestamp()
    ORDER BY claim_expires_at, id
    LIMIT $2 FOR UPDATE SKIP LOCKED
)
UPDATE apalis.jobs j
SET status = 'Failed', done_at = statement_timestamp(), lock_by = NULL,
    claim_token = NULL, claim_expires_at = NULL, lock_at = NULL,
    attempts = attempts + 1,
    last_result = '{"Err": "Re-enqueued due to claim lease expiry."}'::jsonb
FROM expired WHERE j.id = expired.id;
