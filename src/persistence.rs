use std::{
    collections::HashSet,
    time::{SystemTime, UNIX_EPOCH},
};

use apalis_core::{
    backend::persistence::{ClaimToken, DeferredCompletion, DeferredTask, Persistence, TaskEvent},
    task::status::Status,
    worker::context::WorkerContext,
};
use serde_json::Value;
use sqlx::PgPool;

use crate::{
    PgTask,
    config::Config,
    error::Error,
    queries::{
        self, ClaimedResult, ClaimedTask, fetch_next, keep_alive, reenqueue_abandoned,
        reenqueue_orphaned, register_worker,
    },
    sink::push_tasks,
    timestamp::Timestamp,
};

/// Stage a successful parent acknowledgement and its successors in the caller's transaction.
///
/// Returns false for a lost claim or a mismatched worker or queue. Only apply
/// domain writes after true, then commit the outer transaction. Roll it back
/// if the domain update fails. An empty successor list ends the workflow.
/// This does not make external side effects transactional.
pub async fn complete_workflow_step(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    queue: &str,
    worker: &str,
    ack: ClaimedResult,
    successors: Vec<DeferredTask>,
) -> Result<bool, Error> {
    if ack.result.status != Status::Done || ack.result.result.is_err() {
        return Err(Error::InvalidWorkflowTransition);
    }
    let claim = ClaimedTask {
        task_id: ack.result.task_id.clone(),
        claim_token: ack.claim_token.clone(),
    };
    if !queries::claim_is_current(&mut **tx, queue, worker, &claim).await? {
        return Ok(false);
    }
    let tasks = successors
        .into_iter()
        .enumerate()
        .map(|(index, mut successor)| {
            successor
                .idempotency_key
                .get_or_insert_with(|| format!("apalis.workflow/{}/{index}", claim.task_id));
            successor.into_task()
        })
        .collect::<Vec<_>>();
    // A savepoint also rolls back the ACK on client-side encoding errors.
    use sqlx::Acquire;
    let mut step = tx.begin().await?;
    if queries::handle_results(&mut *step, &[ack], worker).await? != 1 {
        step.rollback().await?;
        return Ok(false);
    }
    if !tasks.is_empty() {
        push_tasks(&mut *step, queue, tasks).await?;
    }
    step.commit().await?;
    Ok(true)
}

#[derive(Debug, Clone)]
pub(crate) struct SqlxPersistence {
    pub(crate) pool: PgPool,
    pub(crate) config: Config,
}

impl Persistence for SqlxPersistence {
    type Compact = Vec<u8>;
    type Error = Error;
    type Response = Value;
    async fn register(&mut self, worker: &WorkerContext) -> Result<(), Error> {
        let mut tx = self.pool.begin().await?;
        let dead_for = self.config.orphaned_duration().as_secs();
        let queue = self.config.queue.as_ref();
        let count = reenqueue_orphaned(&mut *tx, queue, dead_for).await?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        register_worker(
            &mut *tx,
            queue,
            worker,
            &Timestamp(now),
            "PgStorage",
            self.config.orphaned_duration(),
        )
        .await?;
        tx.commit().await?;
        if count > 0 {
            tracing::debug!(
                "{count} Re-enqueued orphaned tasks by worker {}",
                worker.name()
            );
        }
        tracing::debug!("Registered Worker: {}", worker.name());
        Ok(())
    }
    async fn heartbeat(&mut self, worker: &WorkerContext) -> Result<(), Error> {
        let mut txn = self.pool.begin().await?;
        let queue = self.config.queue.as_ref();
        let dead_for = self.config.orphaned_duration().as_secs();
        keep_alive(&mut *txn, queue, worker).await?;
        let count = reenqueue_orphaned(&mut *txn, queue, dead_for).await?;
        txn.commit().await?;
        if count > 0 {
            tracing::debug!(
                "Re-enqueued {count} orphaned tasks by worker {}",
                worker.name()
            );
        }
        Ok(())
    }
    async fn fetch_next(&mut self, worker: &WorkerContext) -> Result<Vec<PgTask>, Error> {
        let mut tx = self.pool.begin().await?;
        let mut res = fetch_next(&mut *tx, &self.config, worker).await?;
        tx.commit().await?;
        if self.config.persist_results {
            for task in &mut res {
                // A new buffer for every claimed task, never for a whole worker.
                let pending = DeferredCompletion::default();
                task.inject_data(pending.stager(|bytes: Vec<u8>| Ok(bytes)));
                task.inject_data(pending);
            }
        }
        Ok(res)
    }

    async fn handle_events(
        &mut self,
        messages: Vec<TaskEvent<Self::Response>>,
        worker: &WorkerContext,
    ) -> Result<(), Error> {
        let pool = &self.pool;
        let mut locks = Vec::new();
        let mut acknowledgements = Vec::new();
        let mut transitions = Vec::new();
        for event in messages {
            match event {
                TaskEvent::LockClaimed {
                    task_id,
                    claim_token,
                } => locks.push(ClaimedTask {
                    task_id,
                    claim_token,
                }),
                TaskEvent::CompleteClaimed {
                    result,
                    claim_token,
                } => acknowledgements.push(ClaimedResult {
                    result,
                    claim_token,
                }),
                TaskEvent::CompleteClaimedWithSuccessors {
                    result,
                    claim_token,
                    successors,
                } => {
                    transitions.push((
                        ClaimedResult {
                            result,
                            claim_token,
                        },
                        successors,
                    ));
                }
                TaskEvent::Lock { .. } | TaskEvent::Complete(_) => {
                    return Err(Error::MissingClaimToken);
                }
                _ => {}
            }
        }
        if locks.is_empty() && acknowledgements.is_empty() && transitions.is_empty() {
            return Ok(());
        }
        let acknowledged: HashSet<_> = acknowledgements
            .iter()
            .chain(transitions.iter().map(|(ack, _)| ack))
            .map(|ack| ClaimedTask {
                task_id: ack.result.task_id.clone(),
                claim_token: ack.claim_token.clone(),
            })
            .collect();
        locks.retain(|claim| !acknowledged.contains(claim));
        let mut tx = pool.begin().await?;
        for (ack, successors) in transitions {
            complete_workflow_step(
                &mut tx,
                self.config.queue.as_ref(),
                worker.name(),
                ack,
                successors,
            )
            .await?;
        }
        if !acknowledgements.is_empty() {
            queries::handle_results(&mut *tx, &acknowledgements, worker.name()).await?;
        }
        if !locks.is_empty() {
            queries::lock_tasks(&mut *tx, &locks, worker.name()).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn reenqueue_abandoned(
        &mut self,
        tasks: Vec<PgTask>,
        worker: &WorkerContext,
    ) -> Result<u64, Error> {
        let config = &self.config;
        let pool = &self.pool;
        let mut txn = pool.begin().await?;
        let claims = tasks
            .iter()
            .map(|task| {
                Ok(ClaimedTask {
                    task_id: task.task_id().ok_or(Error::MissingClaimToken)?.clone(),
                    claim_token: task
                        .ctx()
                        .data()
                        .get::<ClaimToken>()
                        .ok_or(Error::MissingClaimToken)?
                        .clone(),
                })
            })
            .collect::<Result<Vec<_>, Error>>()?;
        let queue = config.queue.as_ref();
        let count = reenqueue_abandoned(&mut *txn, queue, worker.name(), &claims).await?;
        txn.commit().await?;
        Ok(count)
    }

    async fn push_tasks(&mut self, tasks: Vec<PgTask>) -> Result<(), Self::Error> {
        let queue = self.config.queue.as_ref();
        let mut tx = self.pool.begin().await?;
        push_tasks(&mut *tx, queue, tasks).await?;
        tx.commit().await?;
        Ok(())
    }
}

#[cfg(test)]
mod workflow_transition_tests {
    use super::*;
    use apalis_core::{
        backend::TaskResult,
        task::{builder::TaskBuilder, metadata::MetadataStore, task_id::TaskId},
    };

    fn child() -> DeferredTask {
        DeferredTask {
            task_id: TaskId::from_ulid(ulid::Ulid::generate()),
            args: b"123".to_vec(),
            metadata: MetadataStore::new(),
            run_at: Some(0),
            max_attempts: Some(3),
            priority: None,
            idempotency_key: None,
        }
    }

    fn transition(parent: &PgTask, successors: Vec<DeferredTask>) -> TaskEvent<Value> {
        TaskEvent::CompleteClaimedWithSuccessors {
            result: TaskResult {
                task_id: parent.task_id().unwrap().clone(),
                attempt: parent.attempt() + 1,
                status: Status::Done,
                result: Ok(Value::Null),
            },
            claim_token: parent.data().get::<ClaimToken>().unwrap().clone(),
            successors,
        }
    }

    async fn status(pool: &PgPool, task_id: &TaskId) -> Option<String> {
        sqlx::query_scalar("SELECT status FROM apalis.jobs WHERE id=$1")
            .bind(task_id.to_string())
            .fetch_optional(pool)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn atomic_successors_reject_stale_and_rollback_partial_fanout() {
        let pool = PgPool::connect(&std::env::var("DATABASE_URL").unwrap())
            .await
            .unwrap();
        crate::PostgresStorage::<()>::setup(&pool).await.unwrap();
        let queue = format!("workflow-transition-{}", ulid::Ulid::generate());
        let worker = WorkerContext::new(&queue);
        let mut backend = SqlxPersistence {
            pool: pool.clone(),
            config: Config::default().queue(&queue).batch_size(1),
        };
        backend.register(&worker).await.unwrap();
        let parent_id = TaskId::from_ulid(ulid::Ulid::generate());
        backend
            .push_tasks(vec![
                TaskBuilder::new(b"0".to_vec())
                    .task_id(parent_id.clone())
                    .run_at_timestamp(0)
                    .build(),
            ])
            .await
            .unwrap();
        let first = backend.fetch_next(&worker).await.unwrap().pop().unwrap();
        backend
            .reenqueue_abandoned(vec![first.clone()], &worker)
            .await
            .unwrap();
        let current = backend.fetch_next(&worker).await.unwrap().pop().unwrap();
        let stale_child = child();
        backend
            .handle_events(vec![transition(&first, vec![stale_child.clone()])], &worker)
            .await
            .unwrap();
        assert_eq!(status(&pool, &stale_child.task_id).await, None);

        // Force a failure in the multi-row child insert, after the fenced parent
        // UPDATE. Parent and first child must roll back together.
        let first_child = child();
        let mut collision = child();
        collision.task_id = parent_id.clone();
        assert!(
            backend
                .handle_events(
                    vec![transition(&current, vec![first_child.clone(), collision])],
                    &worker
                )
                .await
                .is_err()
        );
        assert_eq!(status(&pool, &parent_id).await.as_deref(), Some("Queued"));
        assert_eq!(status(&pool, &first_child.task_id).await, None);

        // The caller may reject a domain transition after the native writes.
        let TaskEvent::CompleteClaimedWithSuccessors {
            result,
            claim_token,
            successors,
        } = transition(&current, vec![first_child.clone()])
        else {
            unreachable!()
        };
        let ack = ClaimedResult {
            result,
            claim_token,
        };
        let mut tx = pool.begin().await.unwrap();
        assert!(
            !complete_workflow_step(
                &mut tx,
                "wrong",
                worker.name(),
                ack.clone(),
                successors.clone()
            )
            .await
            .unwrap()
        );
        assert!(
            !complete_workflow_step(&mut tx, &queue, "wrong", ack.clone(), successors.clone())
                .await
                .unwrap()
        );
        assert!(
            complete_workflow_step(&mut tx, &queue, worker.name(), ack, successors)
                .await
                .unwrap()
        );
        let staged: i64 =
            sqlx::query_scalar("SELECT count(*) FROM apalis.jobs WHERE id=$1 AND status='Pending'")
                .bind(first_child.task_id.to_string())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(staged, 1);
        tx.rollback().await.unwrap();
        assert_eq!(status(&pool, &parent_id).await.as_deref(), Some("Queued"));
        assert_eq!(status(&pool, &first_child.task_id).await, None);

        let second_child = child();
        let event = transition(&current, vec![first_child.clone(), second_child.clone()]);
        backend
            .handle_events(vec![event.clone()], &worker)
            .await
            .unwrap();
        // Replaying an acknowledged event is harmless, even with different children.
        backend
            .handle_events(
                vec![event, transition(&current, vec![stale_child.clone()])],
                &worker,
            )
            .await
            .unwrap();
        assert_eq!(status(&pool, &parent_id).await.as_deref(), Some("Done"));
        assert_eq!(
            status(&pool, &first_child.task_id).await.as_deref(),
            Some("Pending")
        );
        assert_eq!(
            status(&pool, &second_child.task_id).await.as_deref(),
            Some("Pending")
        );
        assert_eq!(status(&pool, &stale_child.task_id).await, None);
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM apalis.jobs WHERE job_type=$1 AND idempotency_key LIKE 'apalis.workflow/%'")
            .bind(&queue).fetch_one(&pool).await.unwrap();
        assert_eq!(count, 2);

        // A terminal step has no successors. Rejecting its domain receipt
        // restores the claim so the same result can be committed once.
        let last = backend.fetch_next(&worker).await.unwrap().pop().unwrap();
        let TaskEvent::CompleteClaimedWithSuccessors {
            result,
            claim_token,
            ..
        } = transition(&last, vec![])
        else {
            unreachable!()
        };
        let terminal = ClaimedResult {
            result,
            claim_token,
        };
        let mut conn = pool.acquire().await.unwrap();
        sqlx::query("CREATE TEMP TABLE workflow_receipt (id text PRIMARY KEY, accepted bool NOT NULL CHECK (accepted))")
            .execute(&mut *conn).await.unwrap();
        use sqlx::Acquire;
        for accepted in [false, true] {
            let mut tx = conn.begin().await.unwrap();
            assert!(
                complete_workflow_step(&mut tx, &queue, worker.name(), terminal.clone(), vec![])
                    .await
                    .unwrap()
            );
            let receipt = sqlx::query("INSERT INTO workflow_receipt VALUES ($1,$2)")
                .bind(terminal.result.task_id.to_string())
                .bind(accepted)
                .execute(&mut *tx)
                .await;
            if accepted {
                receipt.unwrap();
                tx.commit().await.unwrap();
            } else {
                assert_eq!(
                    receipt
                        .unwrap_err()
                        .as_database_error()
                        .unwrap()
                        .code()
                        .as_deref(),
                    Some("23514")
                );
                tx.rollback().await.unwrap();
            }
        }
        let mut tx = conn.begin().await.unwrap();
        assert!(
            !complete_workflow_step(&mut tx, &queue, worker.name(), terminal.clone(), vec![])
                .await
                .unwrap()
        );
        tx.rollback().await.unwrap();
        let receipts: i64 = sqlx::query_scalar("SELECT count(*) FROM workflow_receipt")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert_eq!(receipts, 1);
        assert_eq!(
            status(&pool, &terminal.result.task_id).await.as_deref(),
            Some("Done")
        );
        sqlx::query("DROP TABLE pg_temp.workflow_receipt")
            .execute(&mut *conn)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn expired_parent_cannot_release_successors() {
        let pool = PgPool::connect(&std::env::var("DATABASE_URL").unwrap())
            .await
            .unwrap();
        crate::PostgresStorage::<()>::setup(&pool).await.unwrap();
        let queue = format!("expired-workflow-{}", ulid::Ulid::generate());
        let worker = WorkerContext::new(&queue);
        let mut backend = SqlxPersistence {
            pool: pool.clone(),
            config: Config::default().queue(&queue).batch_size(1),
        };
        backend.register(&worker).await.unwrap();
        let parent_id = TaskId::from_ulid(ulid::Ulid::generate());
        backend
            .push_tasks(vec![
                TaskBuilder::new(b"0".to_vec())
                    .task_id(parent_id.clone())
                    .run_at_timestamp(0)
                    .build(),
            ])
            .await
            .unwrap();
        let parent = backend.fetch_next(&worker).await.unwrap().pop().unwrap();
        sqlx::query(
            "UPDATE apalis.jobs SET expires_at=clock_timestamp() - interval '1 second' WHERE id=$1",
        )
        .bind(parent_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
        let successor = child();
        backend
            .handle_events(vec![transition(&parent, vec![successor.clone()])], &worker)
            .await
            .unwrap();
        assert_eq!(status(&pool, &successor.task_id).await, None);
        assert_ne!(status(&pool, &parent_id).await.as_deref(), Some("Done"));
    }
}
