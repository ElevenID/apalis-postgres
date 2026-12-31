WITH expired AS (
    SELECT id FROM apalis.jobs WHERE job_type = $1
        AND expires_at <= statement_timestamp() AND status NOT IN ('Done', 'Killed')
    ORDER BY expires_at, id LIMIT $2 FOR UPDATE SKIP LOCKED
)
UPDATE apalis.jobs j SET status = 'Killed', job = COALESCE(expired_payload, ''::bytea),
    expired_payload = NULL, claim_token = NULL, claim_expires_at = NULL,
    lock_by = NULL, lock_at = NULL, done_at = statement_timestamp(),
    last_result = '{"Err":"retention_expired"}'::jsonb
FROM expired WHERE j.id = expired.id;
