use crate::Error;
use sqlx::Executor;

/// Scrub expired unfinished payloads and fence any outstanding claims.
pub async fn scrub_expired<E>(executor: &mut E, queue: &str, limit: i64) -> Result<u64, Error>
where
    for<'e> &'e mut E: Executor<'e, Database = sqlx::Postgres>,
{
    Ok(
        sqlx::query_file!("queries/backend/scrub_expired.sql", queue, limit)
            .execute(executor)
            .await?
            .rows_affected(),
    )
}
