use futures::{FutureExt, Sink, TryFutureExt};
use sqlx::{Executor, postgres::types::PgHstore};
use std::{
    pin::Pin,
    task::{Context, Poll},
};
use ulid::Ulid;

use crate::{
    DeliveryOptions, GlobalIdempotencyKey, PgTask,
    backend::PostgresStorage,
    error::Error,
    timestamp::{RunAtMillis, Timestamp},
};

/// Push a batch of tasks to the database
pub fn push_tasks<E>(
    conn: &mut E,
    queue: &str,
    buffer: Vec<PgTask>,
) -> impl futures::Future<Output = Result<(), Error>> + Send
where
    for<'e> &'e mut E: Executor<'e, Database = sqlx::Postgres> + Send,
{
    // Build the multi-row INSERT with UNNEST
    let mut ids = Vec::new();
    let mut job_data = Vec::new();
    let mut run_ats = Vec::new();
    let mut priorities = Vec::new();
    let mut max_attempts_vec = Vec::new();
    let mut metadata = Vec::new();
    let mut idempotency_key: Vec<Option<String>> = Vec::new();
    let mut global_idempotency_keys: Vec<Option<String>> = Vec::new();
    let mut partitions = Vec::<Option<String>>::new();
    let mut order_keys = Vec::<Option<String>>::new();
    let mut expires = Vec::<Option<i64>>::new();
    let mut expired_payloads = Vec::<Option<Vec<u8>>>::new();
    let now = Timestamp::now();
    for task in buffer {
        ids.push(
            task.task_id()
                .map(|id| id.to_string())
                .unwrap_or(Ulid::generate().to_string()),
        );

        let run_at_ms = task
            .ctx()
            .data()
            .get::<RunAtMillis>()
            .map(|t| t.0)
            .or_else(|| task.run_at().unwrap_or(now.0).checked_mul(1000));
        // PostgreSQL supports a wider range; constrain the epoch to year 9999
        // to retain millisecond precision through to_timestamp(double precision).
        let Some(run_at_ms) = run_at_ms.filter(|&ms| ms <= 253_402_300_799_999) else {
            return futures::future::ready(Err(Error::InvalidSchedule)).boxed();
        };
        run_ats.push(run_at_ms as i64);
        priorities.push(task.priority().map(|f| f as i32).unwrap_or_default());
        max_attempts_vec.push(task.max_attempts().map(|f| f as i32).unwrap_or(25));
        metadata.push(PgHstore(
            task.metadata()
                .clone()
                .into_inner()
                .into_iter()
                .map(|(k, v)| (k, Some(v)))
                .collect(),
        ));
        idempotency_key.push(task.idempotency_key().map(|a| a.to_owned()));
        global_idempotency_keys.push(
            task.ctx()
                .data()
                .get::<GlobalIdempotencyKey>()
                .map(|key| key.0.clone()),
        );
        let options = task
            .ctx()
            .data()
            .get::<DeliveryOptions>()
            .cloned()
            .unwrap_or_default();
        if options
            .expires_at_ms
            .is_some_and(|ms| ms > 253_402_300_799_999)
        {
            return futures::future::ready(Err(Error::InvalidSchedule)).boxed();
        }
        partitions.push(options.partition);
        order_keys.push(options.order_key);
        expires.push(options.expires_at_ms.map(|ms| ms as i64));
        expired_payloads.push(options.expired_payload);
        job_data.push(task.args);
    }

    sqlx::query_file!(
        "queries/task/sink.sql",
        &ids,
        &queue,
        &job_data,
        &max_attempts_vec,
        &run_ats,
        &priorities,
        &metadata,
        &idempotency_key as &[Option<String>],
        &global_idempotency_keys as &[Option<String>],
        &partitions as &[Option<String>],
        &order_keys as &[Option<String>],
        &expires as &[Option<i64>],
        &expired_payloads as &[Option<Vec<u8>>]
    )
    .execute(conn)
    .map_ok(|_| ())
    .map_err(|e| e.into())
    .boxed()
}

impl<Args> Sink<PgTask> for PostgresStorage<Args>
where
    Args: Unpin + Send + Sync + 'static,
{
    type Error = Error;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.project().persistence.poll_ready(cx)
    }

    fn start_send(self: Pin<&mut Self>, item: PgTask) -> Result<(), Self::Error> {
        self.project().persistence.start_send(item)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.project().persistence.poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Sink::poll_close(self.project().persistence, cx)
    }
}
