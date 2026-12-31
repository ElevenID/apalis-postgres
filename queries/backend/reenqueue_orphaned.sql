WITH stale AS (
    SELECT
        jobs.id
    FROM
        apalis.jobs
        INNER JOIN apalis.workers ON jobs.lock_by = workers.id
    WHERE
        (
            jobs.status = 'Running'
            OR jobs.status = 'Queued'
        )
        AND NOW() - workers.last_seen >= $1
        AND workers.worker_type = $2 FOR
    UPDATE
        OF jobs SKIP LOCKED
)
UPDATE
    apalis.jobs
SET
    status = CASE WHEN apalis.jobs.claim_expires_at IS NULL THEN 'Pending' ELSE 'Failed' END,
    done_at = CASE WHEN apalis.jobs.claim_expires_at IS NOT NULL THEN statement_timestamp() ELSE NULL END,
    lock_by = NULL,
    claim_token = NULL,
    claim_expires_at = NULL,
    lock_at = NULL,
    attempts = attempts + 1,
    last_result = '{"Err": "Re-enqueued due to worker heartbeat timeout."}'
FROM
    stale
WHERE
    apalis.jobs.id = stale.id;
