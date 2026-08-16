use sqlx::{MySql, MySqlPool};

use crate::{Micros, Store, sqlx::Table};

/// Quote a possibly database-qualified table name for MySQL.
///
/// MySQL calls schemas "databases"; the [`Table`] `schema` field maps to the
/// database name and is quoted with backticks like every other identifier.
fn quoted_table_name(schema: Option<&str>, name: &str) -> String {
    match schema {
        Some(schema) => format!("`{schema}`.`{name}`"),
        None => format!("`{name}`"),
    }
}

/// GCRA store backed by MySQL (>= 5.7.1; 8.x is also supported).
///
/// The `now` timestamp used for rate limiting is read from MySQL itself
/// (`SYSDATE(6)`), mirroring the Postgres backend's `clock_timestamp()`:
/// every process sharing the database agrees on a single clock, so app-side
/// clock skew cannot distort the limit. MySQL has supported fractional-second
/// time functions since 5.6.4, so `now` has full microsecond resolution —
/// unlike the SQLite backend, there is no millisecond quantization cap.
///
/// Oracle MySQL has no `INSERT ... RETURNING` (neither in 5.7 nor in 8.x), so
/// this backend cannot use the single-statement upsert of the Postgres and
/// SQLite backends. Instead, a transaction runs:
///
/// 1. `INSERT ... ON DUPLICATE KEY UPDATE` with a no-op update — this creates
///    the row if missing and holds an exclusive row lock until commit,
///    serializing concurrent writers for the same key;
/// 2. a `SELECT` that reads the row's `tat` together with the database clock;
/// 3. an `UPDATE` when the caller decides a new `tat` must be stored.
///
/// The extra round trip compared to the Postgres/SQLite backends is inherent
/// to the MySQL protocol and identical on 5.7 and 8.0.
///
/// # Example schema
///
/// ```sql
/// CREATE TABLE rate_limits (
///     `key` VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
///     `tat` BIGINT NULL
/// );
/// ```
///
/// `utf8mb4_bin` keeps keys case-sensitive and exact (a case-insensitive
/// collation would collapse e.g. `Key` and `key` into one rate limit entry);
/// `VARCHAR(191)` stays within the 767-byte index limit even on MySQL 5.7
/// configurations where `innodb_large_prefix` is off. `tat` stores the
/// theoretical arrival time as microseconds since the Unix epoch, the same
/// representation used by the other SQL backends.
///
/// MySQL 8 defaults to the `caching_sha2_password` authentication plugin. For
/// non-TLS connections that plugin needs sqlx's RSA auth backend, which this
/// crate deliberately leaves out of the `sqlx-mysql` feature; consumers
/// targeting MySQL 8 without TLS should enable `sqlx/mysql-rsa` in their own
/// `sqlx` dependency (Cargo unifies features across the dependency graph), or
/// configure TLS on the connection.
///
/// MariaDB is not part of the supported/tested matrix.
pub struct SqlxMySqlStore {
    pool: MySqlPool,
    table: Table,
}

impl SqlxMySqlStore {
    pub fn new(pool: MySqlPool, table: Option<Table>) -> Self {
        Self {
            pool,
            table: table.unwrap_or_default(),
        }
    }
}

impl<K> Store<K> for SqlxMySqlStore
where
    K: AsRef<str> + Sync + Send,
{
    type Error = sqlx::Error;

    async fn measure_and_replace<F>(
        &self,
        key: K,
        decide: F,
    ) -> Result<crate::LimitResult, Self::Error>
    where
        F: Fn(crate::Micros, Option<crate::Micros>) -> (crate::LimitResult, Option<crate::Micros>)
            + Send,
    {
        let quoted_table = quoted_table_name(self.table.schema.as_deref(), &self.table.name);
        let key_column = &self.table.key_column;
        let tat_column = &self.table.tat_column;

        let mut tx = self.pool.begin().await?;

        // Ensure the row exists and hold its exclusive lock until commit.
        // On a fresh row this is a plain insert; on an existing row the
        // no-op `ON DUPLICATE KEY UPDATE` still acquires the row lock, which
        // serializes concurrent readers-modify-writers for the same key
        // (the equivalent of `BEGIN IMMEDIATE` in the SQLite backend).
        let mut upsert = sqlx::QueryBuilder::<MySql>::new(format!(
            r#"
                INSERT INTO {quoted_table} (`{key_column}`, `{tat_column}`)
                VALUES (?, NULL)
                ON DUPLICATE KEY UPDATE `{key_column}` = `{key_column}`
            "#,
        ));
        upsert.build().bind(key.as_ref()).execute(&mut *tx).await?;

        // Our own transaction already holds the row lock, so a plain read
        // sees the committed `tat`; no `FOR UPDATE` is needed. The clock is
        // read from the database so every process shares one time source:
        // `SYSDATE(6)` is evaluated at invocation (like Postgres'
        // `clock_timestamp()`) with microsecond resolution, converted to
        // microseconds since the Unix epoch by `UNIX_TIMESTAMP(...) * 1000000`.
        let mut select = sqlx::QueryBuilder::<MySql>::new(format!(
            r#"
                SELECT `{tat_column}`,
                       CAST(UNIX_TIMESTAMP(SYSDATE(6)) * 1000000 AS SIGNED)
                FROM {quoted_table}
                WHERE `{key_column}` = ?
            "#,
        ));
        let (tat, now): (Option<i64>, i64) = select
            .build_query_as()
            .bind(key.as_ref())
            .fetch_one(&mut *tx)
            .await?;
        let now = Micros::from_i64(now);
        let tat = tat.map(Micros::from_i64);
        let (rst, new_tat) = decide(now, tat);
        if let Some(new_tat) = new_tat {
            let mut update = sqlx::QueryBuilder::<MySql>::new(format!(
                r#"
                    UPDATE {quoted_table}
                    SET `{tat_column}` = ?
                    WHERE `{key_column}` = ?
                "#,
            ));
            update
                .build()
                .bind(new_tat.get() as i64)
                .bind(key.as_ref())
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(rst)
    }
}
