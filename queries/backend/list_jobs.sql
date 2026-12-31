SELECT
    CASE WHEN expires_at <= statement_timestamp() AND status NOT IN ('Done', 'Killed') THEN COALESCE(expired_payload, ''::bytea) ELSE job END AS job,
    id, job_type, status, attempts, max_attempts, run_at,
    CASE WHEN expires_at <= statement_timestamp() AND status NOT IN ('Done', 'Killed') THEN NULL ELSE last_result END AS last_result, lock_at, lock_by, done_at, priority, idempotency_key, metadata, claim_token, global_idempotency_key,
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
