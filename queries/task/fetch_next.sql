SELECT
    job, id, job_type, status, attempts, max_attempts, run_at, last_result, lock_at, lock_by, done_at, priority, idempotency_key, metadata, claim_token, global_idempotency_key,
    floor(extract(epoch FROM run_at) * 1000)::bigint AS run_at_ms
FROM
    apalis.get_jobs($1, $2, $3, $4, $5)
