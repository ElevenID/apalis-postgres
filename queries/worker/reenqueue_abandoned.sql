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
    last_result = '{"Err": "Re-enqueued due to worker shutdown"}' :: jsonb
FROM
    apalis.workers, jsonb_array_elements($3::jsonb) AS claim
WHERE
    apalis.jobs.lock_by = apalis.workers.id
    AND (apalis.jobs.status = 'Queued' OR apalis.jobs.status = 'Running')
    AND apalis.workers.worker_type = $1
    AND apalis.workers.id = $2
    AND apalis.jobs.id = claim ->> 'task_id'
    AND apalis.jobs.claim_token = claim ->> 'claim_token';
