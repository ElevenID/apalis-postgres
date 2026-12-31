WITH j AS (
    SELECT
        (value ->> 'task_id')::text AS task_id,
        value ->> 'claim_token' AS claim_token,
        (value ->> 'attempt')::integer AS attempt,
        value -> 'result' AS result,
        value ->> 'status' AS status,
        (value ->> 'retry_delay_millis')::bigint AS retry_delay_millis
    FROM jsonb_array_elements($1::jsonb) AS value
),
locked AS (
    SELECT jobs.id
    FROM apalis.jobs AS jobs
    INNER JOIN j ON j.task_id = jobs.id
    WHERE jobs.lock_by = $2
        AND jobs.claim_token = j.claim_token
        AND jobs.status IN ('Queued', 'Running')
        AND (jobs.claim_expires_at IS NULL OR jobs.claim_expires_at > clock_timestamp())
    AND (jobs.expires_at IS NULL OR jobs.expires_at > clock_timestamp())
    ORDER BY jobs.id
    FOR UPDATE
)
UPDATE apalis.jobs AS jobs
SET
    status = j.status,
    claim_token = NULL,
    claim_expires_at = NULL,
    attempts = j.attempt,
    last_result = j.result,
    done_at = NOW(),
    run_at = CASE
        WHEN j.status = 'Failed'
            AND j.attempt < jobs.max_attempts
            AND j.retry_delay_millis IS NOT NULL
        THEN clock_timestamp() + make_interval(secs => j.retry_delay_millis::double precision / 1000)
        ELSE jobs.run_at
    END
FROM j
INNER JOIN locked ON locked.id = j.task_id
WHERE jobs.id = locked.id AND jobs.claim_token = j.claim_token
    AND (jobs.claim_expires_at IS NULL OR jobs.claim_expires_at > clock_timestamp())
    AND (jobs.expires_at IS NULL OR jobs.expires_at > clock_timestamp());
