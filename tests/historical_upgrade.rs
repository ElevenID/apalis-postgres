#![cfg(feature = "migrate")]

use apalis_postgres::{PgPool, PostgresStorage};

#[tokio::test]
#[ignore = "requires a separate empty disposable PostgreSQL database with extension creation privileges"]
async fn historical_metadata_survives_forward_migration() {
    let pool = PgPool::connect(&std::env::var("APALIS_HISTORICAL_TEST_URL").unwrap())
        .await
        .unwrap();

    PostgresStorage::<()>::migrations()
        .run_to(20261230030000, &pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO apalis.jobs(id,job_type,job,metadata) VALUES(apalis.generate_ulid(),'upgrade-fixture','a'::bytea,hstore('key','legacy-value'))")
        .execute(&pool)
        .await
        .unwrap();

    PostgresStorage::<()>::setup(&pool).await.unwrap();
    PostgresStorage::<()>::setup(&pool).await.unwrap();
    let result: (String, String) = sqlx::query_as(
        "SELECT pg_typeof(metadata)::text, metadata->>'key' FROM apalis.jobs WHERE job_type='upgrade-fixture'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(result, ("jsonb".into(), "legacy-value".into()));

    let applied: bool = sqlx::query_scalar(
        "SELECT success FROM apalis._sqlx_migrations WHERE version=20261230040000",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(applied);
}
