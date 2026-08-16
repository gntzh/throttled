use sqlx::{Sqlite, SqlitePool};

use crate::{Micros, Store, sqlx::Table};

/// Quote a possibly schema-qualified table name for SQLite.
fn quoted_table_name(schema: Option<&str>, name: &str) -> String {
    match schema {
        Some(schema) => format!("\"{schema}\".\"{name}\""),
        None => format!("\"{name}\""),
    }
}

/// GCRA store backed by SQLite.
///
/// The `now` timestamp used for rate limiting is read from SQLite itself
/// (`unixepoch('subsec')`), mirroring the Postgres backend's
/// `clock_timestamp()`: every process sharing the database agrees on a single
/// clock, so app-side clock skew cannot distort the limit. This requires
/// SQLite 3.42+ (the bundled build ships 3.46).
///
/// # Limitation: millisecond clock caps per-key throughput at ~`burst` × 1000 req/s
///
/// SQLite's date functions only have millisecond resolution, so [`Micros`]
/// values are quantized to whole milliseconds (the last three digits are
/// always zero). GCRA paces requests against a `tat` that advances by the
/// quota's `interval` — e.g. 200 µs for `Quota::per_second(5000)` — but the
/// quantized `now` only moves once per millisecond, so at most `burst`
/// requests can be admitted per millisecond. Sustained throughput per key is
/// therefore capped at roughly `burst × 1000` requests/second: a
/// `Quota::per_second(5000)` with the default burst of 1 admits only
/// ~1000 req/s, not 5000 req/s.
///
/// This is a hard throughput cap, not merely timing jitter. To reach the
/// configured rate `R`, set `burst ≥ R / 1000` (e.g. burst 5 for 5000 req/s);
/// that restores aggregate throughput, but requests are still admitted in
/// clumps at millisecond boundaries. If sub-millisecond pacing is required,
/// pass an app-side high-resolution timestamp into the store's SQL instead of
/// reading SQLite's own clock.
pub struct SqlxSqliteStore {
    pool: SqlitePool,
    table: Table,
}

impl SqlxSqliteStore {
    pub fn new(pool: SqlitePool, table: Option<Table>) -> Self {
        Self {
            pool,
            table: table.unwrap_or_default(),
        }
    }
}

impl<K> Store<K> for SqlxSqliteStore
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
        // `BEGIN IMMEDIATE` takes the write lock up front, so the
        // read-modify-write below is atomic even under concurrent access.
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;

        let quoted_table = quoted_table_name(self.table.schema.as_deref(), &self.table.name);
        let key_column = &self.table.key_column;
        let tat_column = &self.table.tat_column;

        // A single upsert returns `now` and the current `tat` in one call,
        // whether or not the row exists. `unixepoch('subsec')` is seconds
        // since the Unix epoch with a fractional part, read from SQLite's
        // clock so every process sharing the database sees the same time
        // (same idea as Postgres' `clock_timestamp()`); SQLite only has
        // millisecond resolution, hence the trailing zeros and the per-key
        // throughput cap described on [`SqlxSqliteStore`]. The `DO UPDATE`
        // assignment is a no-op (mirroring the Postgres backend) that makes
        // `RETURNING` yield the existing row on conflict — `BEGIN IMMEDIATE`
        // is what actually serializes writers here.
        let mut upsert = sqlx::QueryBuilder::<Sqlite>::new(format!(
            r#"
                INSERT INTO {quoted_table} ("{key_column}", "{tat_column}")
                VALUES (?1, NULL)
                ON CONFLICT ("{key_column}")
                DO UPDATE SET "{key_column}" = excluded."{key_column}"
                RETURNING CAST(unixepoch('now', 'subsec') * 1000000 AS INTEGER) AS "now", "{tat_column}"
            "#,
        ));
        let (now, tat): (i64, Option<i64>) = upsert
            .build_query_as()
            .bind(key.as_ref())
            .fetch_one(&mut *tx)
            .await?;
        let now = Micros::from_i64(now);
        let tat = tat.map(Micros::from_i64);
        let (rst, new_tat) = decide(now, tat);
        if let Some(new_tat) = new_tat {
            let mut update = sqlx::QueryBuilder::<Sqlite>::new(format!(
                r#"
                    UPDATE {quoted_table}
                    SET "{tat_column}" = ?1
                    WHERE "{key_column}" = ?2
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
