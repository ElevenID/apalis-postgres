//! Queries needed for polling, updating and exposing tasks.
use apalis_core::{backend::persistence::ClaimToken, task::task_id::TaskId};
use serde::Serialize;

/// Identifies a specific claim of a durable task, not merely its worker.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, Hash)]
pub struct ClaimedTask {
    /// Stable task identifier.
    pub task_id: TaskId,
    /// Unique token returned by the claim operation.
    pub claim_token: ClaimToken,
}

mod fetch_by_id;
mod fetch_next;
mod handle_result;
mod job_admin;
mod keep_alive;
mod list_queues;
mod list_tasks;
mod list_workers;
mod lock_task;
mod metrics;
mod reenqueue_orphaned;
mod register_worker;
mod retry_exhausted;
mod scrub_expired;
mod wait_for;

pub use crate::queries::{
    fetch_next::fetch_next, handle_result::ClaimedResult, handle_result::Payload as ResultPayload,
    handle_result::handle_results, keep_alive::keep_alive, lock_task::lock_tasks,
    reenqueue_orphaned::reenqueue_abandoned, reenqueue_orphaned::reenqueue_orphaned,
    register_worker::register_worker, retry_exhausted::retry_exhausted,
};
pub use crate::sink::push_tasks;
pub use job_admin::{
    JobRecord, claim_is_current, cleanup_terminal, defer_claim, find_global, list_exhausted,
    list_history,
};
pub use scrub_expired::scrub_expired;

#[cfg(test)]
mod claim_fencing_tests {
    use super::*;
    use crate::{Config, PgTask, PostgresStorage};
    use apalis_core::{
        task::{builder::TaskBuilder, status::Status},
        worker::context::WorkerContext,
    };
    use sqlx::PgPool;

    fn claim(task: &PgTask) -> ClaimedTask {
        ClaimedTask {
            task_id: task.task_id().unwrap().clone(),
            claim_token: task.ctx().data().get::<ClaimToken>().unwrap().clone(),
        }
    }

    fn result(claim: &ClaimedTask, attempt: usize) -> ClaimedResult {
        ClaimedResult {
            claim_token: claim.claim_token.clone(),
            result: ResultPayload {
                task_id: claim.task_id.clone(),
                attempt,
                status: Status::Done,
                result: Ok(serde_json::Value::Null),
            },
        }
    }

    // Run with a fresh database owned by an ordinary role with no public
    // schema privileges (DATABASE_URL). Also exercises setup idempotence.
    #[tokio::test]
    async fn restricted_install_and_metadata_roundtrip() {
        let Ok(url) = std::env::var("APALIS_RESTRICTED_TEST_URL") else {
            return;
        };
        let pool = PgPool::connect(&url).await.unwrap();
        PostgresStorage::<()>::setup(&pool).await.unwrap();
        PostgresStorage::<()>::setup(&pool).await.unwrap();
        let extensions: Vec<String> =
            sqlx::query_scalar("SELECT extname FROM pg_extension ORDER BY extname")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(extensions, ["plpgsql"]);
        let public_objects: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_class WHERE relnamespace='public'::regnamespace",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(public_objects, 0);
        let name = format!("restricted-{}", ulid::Ulid::generate());
        let worker = WorkerContext::new(&name);
        let config = Config::default().queue(&name).batch_size(1);
        let mut tx = pool.begin().await.unwrap();
        sqlx::query(
            "INSERT INTO apalis.workers (id,worker_type,storage_name) VALUES ($1,$1,'postgres')",
        )
        .bind(&name)
        .execute(&mut *tx)
        .await
        .unwrap();
        let mut metadata = apalis_core::task::metadata::MetadataStore::new();
        metadata.insert("tenant_id", "tenant-a").unwrap();
        push_tasks(
            &mut *tx,
            &name,
            vec![
                TaskBuilder::new(vec![1])
                    .run_at_timestamp(0)
                    .with_metadata(metadata)
                    .build(),
            ],
        )
        .await
        .unwrap();
        let jobs = list_history(&mut *tx, &name, Some(("tenant_id", "tenant-a")), 1)
            .await
            .unwrap();
        assert_eq!(jobs.len(), 1);
        let tasks = fetch_next(&mut *tx, &config, &worker).await.unwrap();
        assert_eq!(tasks[0].metadata().get("tenant_id"), Some("tenant-a"));
        let claim = claim(&tasks[0]);
        assert_eq!(
            lock_tasks(&mut *tx, std::slice::from_ref(&claim), &name)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            handle_results(&mut *tx, &[result(&claim, 1)], &name)
                .await
                .unwrap(),
            1
        );
        tx.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn stale_events_cannot_mutate_a_reclaimed_task() {
        let pool = PgPool::connect(&std::env::var("DATABASE_URL").unwrap())
            .await
            .unwrap();
        PostgresStorage::<()>::setup(&pool).await.unwrap();
        let name = format!("fencing-{}", ulid::Ulid::generate());
        let worker = WorkerContext::new(&name);
        let config = Config::default().queue(&name).batch_size(1);
        let mut tx = pool.begin().await.unwrap();
        sqlx::query(
            "INSERT INTO apalis.workers (id, worker_type, storage_name) VALUES ($1,$1,'postgres')",
        )
        .bind(&name)
        .execute(&mut *tx)
        .await
        .unwrap();
        push_tasks(
            &mut *tx,
            &name,
            vec![TaskBuilder::new(vec![1]).run_at_timestamp(0).build()],
        )
        .await
        .unwrap();
        let first = claim(&fetch_next(&mut *tx, &config, &worker).await.unwrap()[0]);
        assert_eq!(
            lock_tasks(&mut *tx, std::slice::from_ref(&first), &name)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            reenqueue_abandoned(&mut *tx, &name, &name, std::slice::from_ref(&first))
                .await
                .unwrap(),
            1
        );
        let second = claim(&fetch_next(&mut *tx, &config, &worker).await.unwrap()[0]);
        assert_eq!(first.task_id, second.task_id);
        assert_ne!(first.claim_token, second.claim_token);
        assert_eq!(
            lock_tasks(&mut *tx, std::slice::from_ref(&first), &name)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            reenqueue_abandoned(&mut *tx, &name, &name, std::slice::from_ref(&first))
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            handle_results(&mut *tx, &[result(&first, 1)], &name)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            lock_tasks(&mut *tx, std::slice::from_ref(&second), "foreign-worker")
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            lock_tasks(&mut *tx, std::slice::from_ref(&second), &name)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            handle_results(&mut *tx, &[result(&second, 2)], "foreign-worker")
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            handle_results(&mut *tx, &[result(&second, 2)], &name)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            handle_results(&mut *tx, &[result(&second, 2)], &name)
                .await
                .unwrap(),
            0
        );
        let state: (String, Option<String>, i32) =
            sqlx::query_as("SELECT status, claim_token, attempts FROM apalis.jobs WHERE id=$1")
                .bind(second.task_id.to_string())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(state, ("Done".into(), None, 2));
        tx.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn claim_deferral_preserves_attempt_budget_and_rejects_stale_claims() {
        use std::time::Duration;
        let Ok(url) =
            std::env::var("APALIS_RESTRICTED_TEST_URL").or_else(|_| std::env::var("DATABASE_URL"))
        else {
            return;
        };
        let pool = PgPool::connect(&url).await.unwrap();
        PostgresStorage::<()>::setup(&pool).await.unwrap();
        let queue = format!("deferral-{}", ulid::Ulid::generate());
        let worker = WorkerContext::new(&queue);
        let config = Config::default().queue(&queue).batch_size(1);
        let mut tx = pool.begin().await.unwrap();
        sqlx::query(
            "INSERT INTO apalis.workers (id,worker_type,storage_name) VALUES ($1,$1,'postgres')",
        )
        .bind(&queue)
        .execute(&mut *tx)
        .await
        .unwrap();
        push_tasks(
            &mut *tx,
            &queue,
            vec![
                TaskBuilder::new(vec![1])
                    .run_at_timestamp(0)
                    .max_attempts(1)
                    .build(),
            ],
        )
        .await
        .unwrap();
        let first = claim(&fetch_next(&mut *tx, &config, &worker).await.unwrap()[0]);
        let delay = Duration::from_secs(30);
        assert!(matches!(
            defer_claim(&mut *tx, &queue, &queue, &first, Duration::ZERO).await,
            Err(crate::Error::InvalidDeferralDelay)
        ));
        assert!(
            !defer_claim(&mut *tx, "foreign-queue", &queue, &first, delay)
                .await
                .unwrap()
        );
        assert!(
            !defer_claim(&mut *tx, &queue, "foreign-worker", &first, delay)
                .await
                .unwrap()
        );
        sqlx::query("SAVEPOINT domain_write")
            .execute(&mut *tx)
            .await
            .unwrap();
        assert!(
            defer_claim(&mut *tx, &queue, &queue, &first, delay)
                .await
                .unwrap()
        );
        sqlx::query("ROLLBACK TO SAVEPOINT domain_write")
            .execute(&mut *tx)
            .await
            .unwrap();
        assert!(
            claim_is_current(&mut *tx, &queue, &queue, &first)
                .await
                .unwrap()
        );
        assert!(
            defer_claim(&mut *tx, &queue, &queue, &first, delay)
                .await
                .unwrap()
        );
        assert!(
            !defer_claim(&mut *tx, &queue, &queue, &first, delay)
                .await
                .unwrap()
        );
        let pending: (String, i32, i32, Vec<u8>, bool, bool) = sqlx::query_as(
            "SELECT status,attempts,max_attempts,job,claim_token IS NULL,
                    run_at>clock_timestamp()+interval '20 seconds'
             FROM apalis.jobs WHERE id=$1",
        )
        .bind(first.task_id.to_string())
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(pending, ("Pending".into(), 0, 1, vec![1], true, true));
        assert!(
            fetch_next(&mut *tx, &config, &worker)
                .await
                .unwrap()
                .is_empty()
        );
        // Advance the stored due time deterministically rather than sleep.
        sqlx::query(
            "UPDATE apalis.jobs SET run_at=clock_timestamp()-interval '1 second' WHERE id=$1",
        )
        .bind(first.task_id.to_string())
        .execute(&mut *tx)
        .await
        .unwrap();
        let second = claim(&fetch_next(&mut *tx, &config, &worker).await.unwrap()[0]);
        assert_eq!(first.task_id, second.task_id);
        assert_ne!(first.claim_token, second.claim_token);
        assert!(
            !defer_claim(&mut *tx, &queue, &queue, &first, delay)
                .await
                .unwrap()
        );
        assert_eq!(
            handle_results(&mut *tx, &[result(&first, 1)], &queue)
                .await
                .unwrap(),
            0
        );
        sqlx::query(
            "UPDATE apalis.jobs SET expires_at=clock_timestamp()-interval '1 second' WHERE id=$1",
        )
        .bind(second.task_id.to_string())
        .execute(&mut *tx)
        .await
        .unwrap();
        assert!(
            !defer_claim(&mut *tx, &queue, &queue, &second, delay)
                .await
                .unwrap()
        );
        sqlx::query("UPDATE apalis.jobs SET expires_at=NULL,claim_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1")
            .bind(second.task_id.to_string()).execute(&mut *tx).await.unwrap();
        assert!(
            !defer_claim(&mut *tx, &queue, &queue, &second, delay)
                .await
                .unwrap()
        );
        sqlx::query("UPDATE apalis.jobs SET claim_expires_at=clock_timestamp()+interval '1 minute' WHERE id=$1")
            .bind(second.task_id.to_string()).execute(&mut *tx).await.unwrap();
        assert_eq!(
            handle_results(&mut *tx, &[result(&second, 1)], &queue)
                .await
                .unwrap(),
            1
        );
        let done: (String, i32) =
            sqlx::query_as("SELECT status,attempts FROM apalis.jobs WHERE id=$1")
                .bind(second.task_id.to_string())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(done, ("Done".into(), 1));
        tx.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn concurrent_claims_and_individual_deadlines() {
        use std::time::Duration;
        let pool = PgPool::connect(&std::env::var("DATABASE_URL").unwrap())
            .await
            .unwrap();
        PostgresStorage::<()>::setup(&pool).await.unwrap();
        let queue = format!("leases-{}", ulid::Ulid::generate());
        let first_worker = WorkerContext::new(&format!("{queue}-a"));
        let second_worker = WorkerContext::new(&format!("{queue}-b"));
        let config = Config::default()
            .queue(&queue)
            .batch_size(1)
            .claim_timeout(Duration::from_secs(60));
        let mut tx = pool.begin().await.unwrap();
        for worker in [&first_worker, &second_worker] {
            sqlx::query("INSERT INTO apalis.workers (id, worker_type, storage_name) VALUES ($1,$2,'postgres')")
                .bind(worker.name()).bind(&queue).execute(&mut *tx).await.unwrap();
        }
        push_tasks(
            &mut *tx,
            &queue,
            vec![
                TaskBuilder::new(vec![1])
                    .run_at_timestamp(0)
                    .max_attempts(2)
                    .build(),
                TaskBuilder::new(vec![2])
                    .run_at_timestamp(0)
                    .max_attempts(2)
                    .build(),
            ],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();

        // Hold locks concurrently in separate transactions, proving SKIP LOCKED
        // returns two different jobs rather than handing out duplicate claims.
        let mut a = pool.begin().await.unwrap();
        let mut b = pool.begin().await.unwrap();
        let one = claim(&fetch_next(&mut *a, &config, &first_worker).await.unwrap()[0]);
        let two = claim(&fetch_next(&mut *b, &config, &second_worker).await.unwrap()[0]);
        assert_ne!(one.task_id, two.task_id);
        a.commit().await.unwrap();
        b.commit().await.unwrap();

        let mut conn = pool.acquire().await.unwrap();
        // Only one claim expires. Both workers still have recent heartbeats.
        sqlx::query("UPDATE apalis.jobs SET claim_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1")
            .bind(one.task_id.to_string()).execute(&mut *conn).await.unwrap();
        assert_eq!(
            lock_tasks(&mut *conn, std::slice::from_ref(&one), first_worker.name())
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            handle_results(&mut *conn, &[result(&one, 1)], first_worker.name())
                .await
                .unwrap(),
            0
        );
        let again = claim(
            &fetch_next(&mut *conn, &config, &first_worker)
                .await
                .unwrap()[0],
        );
        assert_eq!(again.task_id, one.task_id);
        assert_ne!(again.claim_token, one.claim_token);
        assert_eq!(
            handle_results(&mut *conn, &[result(&one, 1)], first_worker.name())
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            handle_results(&mut *conn, &[result(&two, 1)], second_worker.name())
                .await
                .unwrap(),
            1
        );
        sqlx::query("UPDATE apalis.jobs SET claim_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1")
            .bind(again.task_id.to_string()).execute(&mut *conn).await.unwrap();
        assert!(
            fetch_next(&mut *conn, &Config::default().queue(&queue), &first_worker)
                .await
                .unwrap()
                .is_empty()
        );
        let state: (String, i32, bool) = sqlx::query_as(
            "SELECT status, attempts, claim_expires_at IS NULL FROM apalis.jobs WHERE id=$1",
        )
        .bind(again.task_id.to_string())
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert_eq!(state, ("Failed".to_owned(), 2, true));
        sqlx::query("DELETE FROM apalis.jobs WHERE job_type=$1")
            .bind(&queue)
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query("DELETE FROM apalis.workers WHERE worker_type=$1")
            .bind(&queue)
            .execute(&mut *conn)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn millisecond_schedule_and_retry() {
        use crate::RunAtMillis;
        use apalis_core::error::RetryAfterError;
        use std::time::Duration;
        let pool = PgPool::connect(&std::env::var("DATABASE_URL").unwrap())
            .await
            .unwrap();
        PostgresStorage::<()>::setup(&pool).await.unwrap();
        let queue = format!("ms-{}", ulid::Ulid::generate());
        let worker = WorkerContext::new(&queue);
        let mut tx = pool.begin().await.unwrap();
        sqlx::query(
            "INSERT INTO apalis.workers (id, worker_type, storage_name) VALUES ($1,$1,'postgres')",
        )
        .bind(&queue)
        .execute(&mut *tx)
        .await
        .unwrap();
        let now: i64 =
            sqlx::query_scalar("SELECT floor(extract(epoch FROM clock_timestamp())*1000)::bigint")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let schedule = now as u64 + 60_123;
        push_tasks(
            &mut *tx,
            &queue,
            vec![
                TaskBuilder::new(vec![1])
                    .data(RunAtMillis(schedule))
                    .priority(100)
                    .build(),
                TaskBuilder::new(vec![2])
                    .data(RunAtMillis(1_001))
                    .max_attempts(2)
                    .build(),
            ],
        )
        .await
        .unwrap();
        let exact: i64 = sqlx::query_scalar("SELECT floor(extract(epoch FROM run_at)*1000)::bigint FROM apalis.jobs WHERE job_type=$1 AND priority=100")
            .bind(&queue).fetch_one(&mut *tx).await.unwrap();
        assert_eq!(exact as u64, schedule);
        let config = Config::default().queue(&queue).batch_size(1);
        let fetched = fetch_next(&mut *tx, &config, &worker).await.unwrap();
        assert_eq!(fetched[0].args, vec![2]);
        assert_eq!(
            fetched[0].ctx().data().get::<RunAtMillis>(),
            Some(&RunAtMillis(1001))
        );
        let mut failed = result(&claim(&fetched[0]), 1);
        failed.result.status = Status::Failed;
        failed.result.result =
            Err(RetryAfterError::new("temporary", Duration::from_millis(250)).to_string());
        let before: i64 =
            sqlx::query_scalar("SELECT floor(extract(epoch FROM clock_timestamp())*1000)::bigint")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(
            handle_results(&mut *tx, &[failed], &queue).await.unwrap(),
            1
        );
        let after: i64 =
            sqlx::query_scalar("SELECT floor(extract(epoch FROM clock_timestamp())*1000)::bigint")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let retry: i64 = sqlx::query_scalar("SELECT floor(extract(epoch FROM run_at)*1000)::bigint FROM apalis.jobs WHERE job_type=$1 AND priority=0")
            .bind(&queue).fetch_one(&mut *tx).await.unwrap();
        assert!((before + 250..=after + 250).contains(&retry));
        assert!(
            fetch_next(&mut *tx, &config, &worker)
                .await
                .unwrap()
                .is_empty()
        );
        tx.rollback().await.unwrap();
    }
    #[tokio::test]
    async fn global_idempotency_and_exhausted_replay() {
        use crate::GlobalIdempotencyKey;
        use sqlx::Acquire;
        let pool = PgPool::connect(&std::env::var("DATABASE_URL").unwrap())
            .await
            .unwrap();
        PostgresStorage::<()>::setup(&pool).await.unwrap();
        let queue = format!("global-{}", ulid::Ulid::generate());
        let other = format!("{queue}-other");
        let worker = WorkerContext::new(&queue);
        let mut tx = pool.begin().await.unwrap();
        sqlx::query(
            "INSERT INTO apalis.workers (id, worker_type, storage_name) VALUES ($1,$1,'postgres')",
        )
        .bind(&queue)
        .execute(&mut *tx)
        .await
        .unwrap();
        let task = || {
            TaskBuilder::new(vec![42])
                .data(GlobalIdempotencyKey(queue.clone()))
                .run_at_timestamp(0)
                .max_attempts(1)
                .build()
        };
        push_tasks(&mut *tx, &queue, vec![task()]).await.unwrap();
        let mut savepoint = tx.begin().await.unwrap();
        let err = push_tasks(&mut *savepoint, &other, vec![task()])
            .await
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::Database(ref error) if error.as_database_error().is_some_and(|db| db.code().as_deref()==Some("23505")))
        );
        savepoint.rollback().await.unwrap();
        let config = Config::default().queue(&queue).batch_size(1);
        let fetched = fetch_next(&mut *tx, &config, &worker).await.unwrap();
        assert_eq!(
            fetched[0].ctx().data().get::<GlobalIdempotencyKey>(),
            Some(&GlobalIdempotencyKey(queue.clone()))
        );
        let first = claim(&fetched[0]);
        assert!(
            !retry_exhausted(&mut *tx, &queue, &first.task_id)
                .await
                .unwrap()
        );
        let mut failed = result(&first, 1);
        failed.result.status = Status::Failed;
        failed.result.result = Err("failed once".into());
        assert_eq!(
            handle_results(&mut *tx, &[failed], &queue).await.unwrap(),
            1
        );
        assert!(
            !retry_exhausted(&mut *tx, &other, &first.task_id)
                .await
                .unwrap()
        );
        assert!(
            retry_exhausted(&mut *tx, &queue, &first.task_id)
                .await
                .unwrap()
        );
        assert!(
            !retry_exhausted(&mut *tx, &queue, &first.task_id)
                .await
                .unwrap()
        );
        let fetched = fetch_next(&mut *tx, &config, &worker).await.unwrap();
        let second = claim(&fetched[0]);
        assert_eq!(first.task_id, second.task_id);
        assert_ne!(first.claim_token, second.claim_token);
        assert_eq!(fetched[0].args, vec![42]);
        assert_eq!(
            handle_results(&mut *tx, &[result(&first, 1)], &queue)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            handle_results(&mut *tx, &[result(&second, 1)], &queue)
                .await
                .unwrap(),
            1
        );
        assert!(
            !retry_exhausted(&mut *tx, &queue, &second.task_id)
                .await
                .unwrap()
        );
        tx.rollback().await.unwrap();
    }
    #[tokio::test]
    async fn partition_ordering_retention_and_admin() {
        use crate::{DeliveryOptions, GlobalIdempotencyKey};
        let pool = PgPool::connect(&std::env::var("DATABASE_URL").unwrap())
            .await
            .unwrap();
        PostgresStorage::<()>::setup(&pool).await.unwrap();
        let queue = format!("routing-{}", ulid::Ulid::generate());
        let worker = WorkerContext::new(&queue);
        let mut tx = pool.begin().await.unwrap();
        sqlx::query(
            "INSERT INTO apalis.workers(id,worker_type,storage_name) VALUES($1,$1,'postgres')",
        )
        .bind(&queue)
        .execute(&mut *tx)
        .await
        .unwrap();
        let task = |key: &str, partition: &str, order: &str, expires_at_ms| {
            TaskBuilder::new(key.as_bytes().to_vec())
                .data(GlobalIdempotencyKey(format!("{queue}-{key}")))
                .data(DeliveryOptions {
                    partition: Some(partition.into()),
                    order_key: Some(order.into()),
                    expires_at_ms,
                    expired_payload: Some(b"redacted".to_vec()),
                })
                .run_at_timestamp(0)
                .max_attempts(1)
                .build()
        };
        push_tasks(
            &mut *tx,
            &queue,
            vec![
                task("b", "p", "b", None),
                task("a", "p", "a", None),
                task("other", "q", "0", None),
                task("expired", "p", "0", Some(1)),
            ],
        )
        .await
        .unwrap();
        let expired = find_global(&mut *tx, &queue, &format!("{queue}-expired"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(expired.job, b"redacted");
        let read = sqlx::query_file_as!(
            crate::from_row::PgTaskRow,
            "queries/task/find_by_id.sql",
            expired.id
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(read.job.as_deref(), Some(b"redacted".as_slice()));

        let config = Config::default().queue(&queue).partition("p").batch_size(2);
        let fetched = fetch_next(&mut *tx, &config, &worker).await.unwrap();
        assert_eq!(
            fetched
                .iter()
                .map(|t| t.args.as_slice())
                .collect::<Vec<_>>(),
            vec![b"a".as_slice(), b"b".as_slice()]
        );
        let expired = find_global(&mut *tx, &queue, &format!("{queue}-expired"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(expired.status, "Killed");
        assert_eq!(expired.job, b"redacted");
        assert!(
            claim_is_current(&mut *tx, &queue, worker.name(), &claim(&fetched[0]))
                .await
                .unwrap()
        );
        let mut failure = result(&claim(&fetched[0]), 1);
        failure.result.status = Status::Failed;
        failure.result.result = Err("bad".into());
        handle_results(&mut *tx, &[failure], &queue).await.unwrap();
        assert!(
            !claim_is_current(&mut *tx, &queue, worker.name(), &claim(&fetched[0]))
                .await
                .unwrap()
        );
        assert_eq!(list_exhausted(&mut *tx, &queue, 10).await.unwrap().len(), 1);
        assert_eq!(
            list_history(&mut *tx, &queue, None, 10)
                .await
                .unwrap()
                .len(),
            4
        );
        let all = fetch_next(&mut *tx, &Config::default().queue(&queue), &worker)
            .await
            .unwrap();
        assert_eq!(all[0].args, b"other");
        assert_eq!(
            cleanup_terminal(&mut *tx, &queue, 4_102_444_800_000)
                .await
                .unwrap(),
            2
        );
        tx.rollback().await.unwrap();
    }
}
