use std::num::NonZeroU32;
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::time::Duration;

use gcra_rate_limit::sqlx::{SqlxMySqlStore, Table};
use gcra_rate_limit::{LimitResult, Micros, Quota, RateLimiter, Store, StoreLimiter};
use sqlx::mysql::{MySqlPool, MySqlPoolOptions};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

const DDL: &str = "CREATE TABLE rate_limits (
    `key` VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
    `tat` BIGINT NULL
)";

const CUSTOM_DDL: &str = "CREATE TABLE custom_limits (
    `k` VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
    `last` BIGINT NULL
)";

struct TestDb {
    _container: ContainerAsync<GenericImage>,
    pool: MySqlPool,
}

/// MySQL image tag; override with `SQLX_MYSQL_IMAGE_TAG` to run the matrix
/// against another version (e.g. `8.0` or `8.4`).
fn mysql_tag() -> String {
    std::env::var("SQLX_MYSQL_IMAGE_TAG").unwrap_or_else(|_| "5.7".to_owned())
}

fn docker_available() -> bool {
    static AVAILABLE: OnceLock<bool> = OnceLock::new();
    *AVAILABLE.get_or_init(|| {
        Command::new("docker")
            .arg("info")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    })
}

/// Connect with retries: on a fresh `mysql:5.7` container the official image
/// first starts a temporary `mysqld --skip-networking` for initialization
/// that also logs "ready for connections", then shuts it down and starts the
/// real server a few seconds later. The container wait above therefore fires
/// early, so the first TCP connections can fail while the real server is not
/// listening yet. Retrying until the handshake succeeds is version-agnostic
/// and also tolerates a slow first boot.
async fn connect_with_retry(url: &str, max_connections: u32) -> MySqlPool {
    const ATTEMPTS: u32 = 60;
    const RETRY_DELAY: Duration = Duration::from_millis(500);

    let mut last_err = None;
    for attempt in 0..ATTEMPTS {
        match MySqlPoolOptions::new()
            .max_connections(max_connections)
            .connect(url)
            .await
        {
            Ok(pool) => return pool,
            Err(err) => {
                last_err = Some(err);
                if attempt + 1 < ATTEMPTS {
                    tokio::time::sleep(RETRY_DELAY).await;
                }
            }
        }
    }
    panic!(
        "connect to mysql after {ATTEMPTS} attempts: {}",
        last_err.expect("at least one attempt ran")
    );
}

async fn setup_with_ddl(max_connections: u32, ddl: &'static str) -> TestDb {
    let container = GenericImage::new("mysql".to_owned(), mysql_tag())
        .with_exposed_port(3306.tcp())
        // MySQL 5.7 logs `mysqld: ready for connections.` without a path
        // prefix, while 8.x logs `/usr/sbin/mysqld: ready for connections.`;
        // the shared substring covers both.
        .with_wait_for(WaitFor::message_on_either_std(
            "mysqld: ready for connections.",
        ))
        .with_env_var("MYSQL_ROOT_PASSWORD", "root")
        .with_env_var("MYSQL_DATABASE", "test")
        .start()
        .await
        .expect("mysql testcontainer should start");

    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(3306)
        .await
        .expect("mapped mysql port");
    let url = format!("mysql://root:root@{host}:{port}/test");
    let pool = connect_with_retry(&url, max_connections).await;
    sqlx::query(ddl).execute(&pool).await.expect("create table");
    TestDb {
        _container: container,
        pool,
    }
}

async fn setup(max_connections: u32) -> TestDb {
    setup_with_ddl(max_connections, DDL).await
}

/// Returns true when the test should run; when Docker is missing, prints a
/// skip notice and returns false so `cargo test` stays green without Docker.
fn require_docker() -> bool {
    if docker_available() {
        true
    } else {
        eprintln!("skipped: Docker unavailable; mysql integration tests require a Docker daemon");
        false
    }
}

#[tokio::test]
async fn allows_burst_then_limits() {
    if !require_docker() {
        return;
    }
    // Keep `db` (and with it the container) alive for the whole test: the
    // container is removed on drop, so destructuring it away here would
    // delete the MySQL server while the pool is still using it.
    let db = setup(1).await;
    let limiter = StoreLimiter::new(SqlxMySqlStore::new(db.pool, None));

    let quota =
        Quota::per_second(NonZeroU32::new(2).unwrap()).with_burst(NonZeroU32::new(2).unwrap());

    assert!(limiter.check("key", quota).await.unwrap().is_allowed());
    assert!(limiter.check("key", quota).await.unwrap().is_allowed());
    assert!(!limiter.check("key", quota).await.unwrap().is_allowed());
}

#[tokio::test]
async fn concurrent_checks_are_atomic() {
    if !require_docker() {
        return;
    }
    let db = setup(4).await;
    let limiter = std::sync::Arc::new(StoreLimiter::new(SqlxMySqlStore::new(db.pool, None)));
    let quota =
        Quota::per_second(NonZeroU32::new(2).unwrap()).with_burst(NonZeroU32::new(4).unwrap());

    let mut tasks = Vec::new();
    for _ in 0..16 {
        let limiter = std::sync::Arc::clone(&limiter);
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
}

#[tokio::test]
async fn now_is_current_unix_time() {
    if !require_docker() {
        return;
    }
    let db = setup(1).await;
    let store = SqlxMySqlStore::new(db.pool, None);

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
        "now from MySQL ({observed:?}) is not close to the wall clock ({expected:?})"
    );
}

#[tokio::test]
async fn custom_table_and_columns_work() {
    if !require_docker() {
        return;
    }
    let db = setup_with_ddl(1, CUSTOM_DDL).await;
    let table = Table::new(Some("test"), "custom_limits", "k", "last").unwrap();
    let limiter = StoreLimiter::new(SqlxMySqlStore::new(db.pool, Some(table)));

    let quota =
        Quota::per_second(NonZeroU32::new(1).unwrap()).with_burst(NonZeroU32::new(1).unwrap());

    assert!(limiter.check("key", quota).await.unwrap().is_allowed());
    assert!(!limiter.check("key", quota).await.unwrap().is_allowed());
}

#[tokio::test]
async fn server_version_is_in_supported_matrix() {
    if !require_docker() {
        return;
    }
    let db = setup(1).await;
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(
        version.starts_with("5.7") || version.starts_with("8."),
        "unexpected MySQL version: {version}"
    );
}
