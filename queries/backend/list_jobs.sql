SELECT
    job, id, job_type, status, attempts, max_attempts, run_at, last_result, lock_at, lock_by, done_at, priority, idempotency_key, metadata, claim_token, global_idempotency_key,
    floor(extract(epoch FROM run_at) * 1000)::bigint AS run_at_ms
FROM
    apalis.jobs
WHERE
    status = $1
    AND job_type = $2
ORDER BY
    done_at DESC,
    run_at DESC
LIMIT
    $3 OFFSET $4
