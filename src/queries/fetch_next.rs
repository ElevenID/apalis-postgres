use apalis_core::worker::context::WorkerContext;
use sqlx::Executor;

use crate::{PgTask, config::Config, error::Error};

/// Fetch and fence the next batch of tasks from PostgreSQL
pub async fn fetch_next<E>(
    conn: &mut E,
    config: &Config,
    worker: &WorkerContext,
) -> Result<Vec<PgTask>, Error>
where
    for<'e> &'e mut E: Executor<'e, Database = sqlx::Postgres>,
{
    use crate::from_row::PgTaskRow;
    let job_type = config.queue.as_ref();
    let buffer_size = config.batch_size as i32;
    let worker = worker.name();

    let lease_ms = config
        .claim_timeout
        .map(|timeout| {
            let millis = timeout.as_millis();
            let millis = millis + u128::from(timeout.subsec_nanos() % 1_000_000 != 0);
            // Bound the interval, avoiding timestamp overflow and zero-length claims.
            if millis == 0 || millis > i32::MAX as u128 * 1000 {
                return Err(Error::InvalidClaimTimeout);
            }
            Ok(millis as i64)
        })
        .transpose()?;
    // Recover expired claims even when this worker has no lease configured:
    // the deadline is persisted on the individual job, not on this worker.
    sqlx::query_file!(
        "queries/backend/reenqueue_expired.sql",
        job_type,
        buffer_size as i64
    )
    .execute(&mut *conn)
    .await?;

    super::scrub_expired(&mut *conn, job_type, i64::from(buffer_size)).await?;

    sqlx::query_file_as!(
        PgTaskRow,
        "queries/task/fetch_next.sql",
        worker,
        job_type,
        buffer_size,
        lease_ms,
        config.partition.as_deref()
    )
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(|row| {
        if row.claim_token.is_none() {
            return Err(Error::MissingClaimToken);
        }
        row.try_into()
    })
    .collect()
}
