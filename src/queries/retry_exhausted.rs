use apalis_core::task::task_id::TaskId;
use sqlx::Executor;

use crate::Error;

/// Requeue an exhausted failed job, retaining its payload, identity and keys.
/// Returns false if the job is absent, belongs to another queue, or is not exhausted.
/// Does not replay completed or currently claimed work.
pub async fn retry_exhausted<E>(executor: &mut E, queue: &str, id: &TaskId) -> Result<bool, Error>
where
    for<'e> &'e mut E: Executor<'e, Database = sqlx::Postgres>,
{
    let id = id.to_string();
    let result = sqlx::query_file!("queries/task/retry_exhausted.sql", queue, id)
        .execute(executor)
        .await?;
    Ok(result.rows_affected() == 1)
}
