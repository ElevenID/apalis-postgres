//! Queue-scoped administration, independent of worker context.
use crate::Error;
use sqlx::{Executor, Postgres};

/// Native inspection record. Active claim credentials are deliberately omitted.
#[derive(Debug, sqlx::FromRow)]
pub struct JobRecord {
    pub id: String,
    pub global_idempotency_key: Option<String>,
    pub status: String,
    pub attempts: i32,
    pub max_attempts: i32,
    pub job: Vec<u8>,
    pub metadata: Option<serde_json::Value>,
    pub last_result: Option<serde_json::Value>,
    pub done_at_ms: Option<i64>,
}
macro_rules! record { ($tail:literal) => { concat!("SELECT id, global_idempotency_key, status, attempts, max_attempts, CASE WHEN expires_at<=statement_timestamp() AND status NOT IN ('Done','Killed') THEN COALESCE(expired_payload,''::bytea) ELSE job END AS job, metadata, CASE WHEN expires_at<=statement_timestamp() AND status NOT IN ('Done','Killed') THEN NULL ELSE last_result END AS last_result, floor(extract(epoch FROM done_at)*1000)::bigint AS done_at_ms FROM apalis.jobs ", $tail) }; }

/// Look up a job by global key, scoped to its queue.
pub async fn find_global<'e, E>(conn: E, queue: &str, key: &str) -> Result<Option<JobRecord>, Error>
where
    E: Executor<'e, Database = Postgres>,
{
    Ok(
        sqlx::query_as::<_, JobRecord>(record!("WHERE job_type=$1 AND global_idempotency_key=$2"))
            .bind(queue)
            .bind(key)
            .fetch_optional(conn)
            .await?,
    )
}

/// List exhausted failures, newest first, excluding expired payloads.
pub async fn list_exhausted<'e, E>(
    conn: E,
    queue: &str,
    limit: i64,
) -> Result<Vec<JobRecord>, Error>
where
    E: Executor<'e, Database = Postgres>,
{
    Ok(sqlx::query_as::<_,JobRecord>(record!("WHERE job_type=$1 AND status='Failed' AND attempts>=max_attempts AND (expires_at IS NULL OR expires_at>statement_timestamp()) ORDER BY done_at DESC NULLS LAST, global_idempotency_key COLLATE \"C\", id LIMIT $2"))
        .bind(queue).bind(limit).fetch_all(conn).await?)
}

/// Select historical jobs by optional exact metadata key/value, in stable order.
pub async fn list_history<'e, E>(
    conn: E,
    queue: &str,
    filter: Option<(&str, &str)>,
    limit: i64,
) -> Result<Vec<JobRecord>, Error>
where
    E: Executor<'e, Database = Postgres>,
{
    let (key, value) = filter.map_or((None, None), |(k, v)| (Some(k), Some(v)));
    Ok(sqlx::query_as::<_,JobRecord>(record!("WHERE job_type=$1 AND ($2::text IS NULL OR metadata ->> $2 = $3) ORDER BY order_key COLLATE \"C\" NULLS LAST, run_at, id LIMIT $4"))
        .bind(queue).bind(key).bind(value).bind(limit).fetch_all(conn).await?)
}

/// Delete terminal records before a retention cutoff; never deletes active claims.
pub async fn cleanup_terminal<'e, E>(conn: E, queue: &str, before_ms: i64) -> Result<u64, Error>
where
    E: Executor<'e, Database = Postgres>,
{
    Ok(sqlx::query("DELETE FROM apalis.jobs WHERE job_type=$1 AND done_at < to_timestamp($2::double precision/1000) AND claim_token IS NULL AND (status IN ('Done','Killed') OR (status='Failed' AND attempts>=max_attempts))")
        .bind(queue).bind(before_ms).execute(conn).await?.rows_affected())
}

/// Check the current claim immediately before an external side effect.
/// This is a point-in-time check, not an exactly-once guarantee.
pub async fn claim_is_current<'e, E>(
    conn: E,
    queue: &str,
    worker: &str,
    claim: &super::ClaimedTask,
) -> Result<bool, Error>
where
    E: Executor<'e, Database = Postgres>,
{
    Ok(sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM apalis.jobs WHERE job_type=$1 AND lock_by=$2 AND id=$3 AND claim_token=$4 AND status IN ('Queued','Running') AND (claim_expires_at IS NULL OR claim_expires_at>clock_timestamp()) AND (expires_at IS NULL OR expires_at>clock_timestamp()))")
        .bind(queue).bind(worker).bind(claim.task_id.to_string()).bind(&claim.claim_token.0).fetch_one(conn).await?)
}

/// Defer a live claim without consuming a retry attempt.
///
/// Use only when work has not been performed (for example, an open circuit
/// breaker or a prerequisite that is not ready). This is not a failure retry
/// and must not be used to acknowledge an external side effect. The original
/// attempt budget, payload, metadata and expiry are unchanged. A stale,
/// foreign, expired or already completed claim returns `false`.
///
/// Like the other claim-fenced operations, this accepts an existing database
/// transaction so a caller can commit its own domain deferral atomically.
/// Handlers using manual persistence should disable automatic result ACKs.
pub async fn defer_claim<'e, E>(
    conn: E,
    queue: &str,
    worker: &str,
    claim: &super::ClaimedTask,
    delay: std::time::Duration,
) -> Result<bool, Error>
where
    E: Executor<'e, Database = Postgres>,
{
    let millis = delay.as_nanos().div_ceil(1_000_000);
    if millis == 0 || millis > i32::MAX as u128 * 1000 {
        return Err(Error::InvalidDeferralDelay);
    }
    let millis = millis as i64;
    Ok(sqlx::query(
        "WITH locked AS (
             SELECT id FROM apalis.jobs
             WHERE job_type=$1 AND lock_by=$2 AND id=$3 AND claim_token=$4
               AND status IN ('Queued','Running')
             FOR UPDATE
         )
         UPDATE apalis.jobs AS jobs
         SET status='Pending', run_at=clock_timestamp()+make_interval(secs=>$5::double precision/1000),
             lock_by=NULL, lock_at=NULL, claim_token=NULL, claim_expires_at=NULL, done_at=NULL
         FROM locked
         WHERE jobs.id=locked.id AND jobs.claim_token=$4 AND jobs.lock_by=$2
           AND jobs.job_type=$1 AND jobs.status IN ('Queued','Running')
           AND jobs.attempts<jobs.max_attempts
           AND (jobs.claim_expires_at IS NULL OR jobs.claim_expires_at>clock_timestamp())
           AND (jobs.expires_at IS NULL OR jobs.expires_at>clock_timestamp())",
    )
    .bind(queue)
    .bind(worker)
    .bind(claim.task_id.to_string())
    .bind(&claim.claim_token.0)
    .bind(millis)
    .execute(conn)
    .await?
    .rows_affected() == 1)
}
