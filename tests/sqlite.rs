use std::num::NonZeroU32;
use std::sync::Arc;

use gcra_rate_limit::sqlx::SqlxSqliteStore;
use gcra_rate_limit::{LimitResult, Micros, Quota, RateLimiter, Store, StoreLimiter};
use sqlx::sqlite::SqlitePoolOptions;

async fn create_pool(url: &str, max_connections: u32) -> sqlx::SqlitePool {
    let pool = SqlitePoolOptions::new()
        .max_connections(max_connections)
        .connect(url)
        .await
        .unwrap();
    sqlx::query(
        "CREATE TABLE rate_limits (
            key TEXT PRIMARY KEY NOT NULL,
            tat INTEGER
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool
}

#[tokio::test]
async fn allows_burst_then_limits() {
    let pool = create_pool("sqlite::memory:", 1).await;
    let limiter = StoreLimiter::new(SqlxSqliteStore::new(pool, None));

    let quota =
        Quota::per_second(NonZeroU32::new(2).unwrap()).with_burst(NonZeroU32::new(2).unwrap());

    assert!(limiter.check("key", quota).await.unwrap().is_allowed());
    assert!(limiter.check("key", quota).await.unwrap().is_allowed());
    assert!(!limiter.check("key", quota).await.unwrap().is_allowed());
}

#[tokio::test]
async fn concurrent_checks_are_atomic() {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("gcra-sqlite-{}-{nanos}.db", std::process::id()));
    let url = format!("sqlite://{}?mode=rwc", dir.display());

    let pool = create_pool(&url, 4).await;
    let limiter = Arc::new(StoreLimiter::new(SqlxSqliteStore::new(pool, None)));
    let quota =
        Quota::per_second(NonZeroU32::new(2).unwrap()).with_burst(NonZeroU32::new(4).unwrap());

    let mut tasks = Vec::new();
    for _ in 0..16 {
        let limiter = Arc::clone(&limiter);
        tasks.push(tokio::spawn(async move {
            limiter.check("key", quota).await.unwrap().is_allowed()
        }));
    }

    let mut allowed = 0;
    for task in tasks {
        if task.await.unwrap() {
            allowed += 1;
        }
    }

    assert_eq!(allowed, 4);

    drop(limiter);
    let _ = std::fs::remove_file(&dir);
    let _ = std::fs::remove_file(dir.with_extension("db-wal"));
    let _ = std::fs::remove_file(dir.with_extension("db-shm"));
}

#[tokio::test]
async fn now_is_current_unix_time() {
    let pool = create_pool("sqlite::memory:", 1).await;
    let store = SqlxSqliteStore::new(pool, None);

    let observed = std::sync::Arc::new(std::sync::Mutex::new(None));
    let captured = std::sync::Arc::clone(&observed);
    store
        .measure_and_replace("key", move |now, _| {
            *captured.lock().unwrap() = Some(now);
            (
                LimitResult::Limited {
                    retry_after: std::time::Duration::ZERO,
                    reset_after: std::time::Duration::ZERO,
                },
                None,
            )
        })
        .await
        .unwrap();

    let observed = observed.lock().unwrap().unwrap();
    let expected = Micros::from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap(),
    );
    assert!(
        expected.get().abs_diff(observed.get()) < 5_000_000,
        "now from SQLite ({observed:?}) is not close to the wall clock ({expected:?})"
    );
}
