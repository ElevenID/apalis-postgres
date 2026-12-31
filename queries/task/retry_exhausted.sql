UPDATE apalis.jobs
SET status = 'Pending', attempts = 0, run_at = statement_timestamp(),
    done_at = NULL, last_result = NULL, lock_by = NULL,
    lock_at = NULL, claim_token = NULL, claim_expires_at = NULL
WHERE job_type = $1 AND id = $2 AND status = 'Failed'
    AND attempts >= max_attempts AND claim_token IS NULL
    AND (expires_at IS NULL OR expires_at > statement_timestamp());
