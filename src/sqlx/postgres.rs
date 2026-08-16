use sqlx::{PgPool, Postgres};

use crate::{Micros, Store, sqlx::Table};

/// Quote a possibly schema-qualified table name for Postgres.
fn quoted_table_name(schema: Option<&str>, name: &str) -> String {
    match schema {
        Some(schema) => format!("\"{schema}\".\"{name}\""),
        None => format!("\"{name}\""),
    }
}

pub struct SqlxPostgresStore {
    pool: PgPool,
    table: Table,
}

impl SqlxPostgresStore {
    pub fn new(pool: PgPool, table: Option<Table>) -> Self {
        Self {
            pool,
            table: table.unwrap_or_default(),
        }
    }
}

impl<K> Store<K> for SqlxPostgresStore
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
        let mut upsert = sqlx::QueryBuilder::<Postgres>::new(format!(
            r#"
                INSERT INTO {quoted_table} ("{key_column}", "{tat_column}")
                VALUES ($1, null)
                ON CONFLICT ("{key_column}")
                DO UPDATE SET 
                    "{key_column}" = EXCLUDED."{key_column}"
                RETURNING (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint, "{tat_column}"
            "#,
        ));
        let mut tx = self.pool.begin().await?;
        let (now, tat): (i64, Option<i64>) = upsert
            .build_query_as()
            .bind(key.as_ref())
            .fetch_one(&mut *tx)
            .await?;
        let now = Micros::from_i64(now);
        let tat = tat.map(Micros::from_i64);
        let (rst, new_tat) = decide(now, tat);
        if let Some(new_tat) = new_tat {
            let mut update = sqlx::QueryBuilder::<Postgres>::new(format!(
                r#"
                UPDATE {quoted_table}
                SET "{tat_column}" = $1
                WHERE "{key_column}" = $2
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
