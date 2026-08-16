use std::borrow::Cow;

#[cfg(feature = "sqlx-postgres")]
mod postgres;
#[cfg(feature = "sqlx-postgres")]
pub use postgres::SqlxPostgresStore;

#[cfg(feature = "sqlx-mysql")]
mod mysql;
#[cfg(feature = "sqlx-mysql")]
pub use mysql::SqlxMySqlStore;

#[cfg(feature = "sqlx-sqlite")]
mod sqlite;
#[cfg(feature = "sqlx-sqlite")]
pub use sqlite::SqlxSqliteStore;

macro_rules! table {
    ($table:literal) => {
        table!($table, "key", "tat")
    };
    ($table:literal, $key:literal) => {
        table!($table, $key, "tat")
    };
    ($table:literal, $key:literal, $tat:literal) => {{
        const _: () = assert!(
            $crate::sqlx::Table::valid_ident($table)
                && $crate::sqlx::Table::valid_ident($key)
                && $crate::sqlx::Table::valid_ident($tat)
        );

        $crate::sqlx::Table::from_static(None, $table, $key, $tat)
    }};
    ($schema:literal, $table:literal, $key:literal, $tat:literal) => {{
        const _: () = assert!(
            $crate::sqlx::Table::valid_ident($schema)
                && $crate::sqlx::Table::valid_ident($table)
                && $crate::sqlx::Table::valid_ident($key)
                && $crate::sqlx::Table::valid_ident($tat)
        );
        $crate::sqlx::Table::from_static(Some($schema), $table, $key, $tat)
    }};
}

pub struct Table {
    schema: Option<Cow<'static, str>>,
    name: Cow<'static, str>,
    key_column: Cow<'static, str>,
    tat_column: Cow<'static, str>,
}

impl Default for Table {
    fn default() -> Self {
        table!("rate_limits", "key", "tat")
    }
}

impl Table {
    pub const fn from_static(
        schema: Option<&'static str>,
        name: &'static str,
        key_column: &'static str,
        tat_column: &'static str,
    ) -> Self {
        assert!(Self::valid_ident(name), "invalid table name");
        assert!(Self::valid_ident(key_column), "invalid key column name");
        assert!(Self::valid_ident(tat_column), "invalid tat column name");
        if let Some(schema) = schema {
            assert!(Self::valid_ident(schema), "invalid schema name");
        }
        Self {
            schema: match schema {
                Some(schema) => Some(Cow::Borrowed(schema)),
                None => None,
            },
            name: Cow::Borrowed(name),
            key_column: Cow::Borrowed(key_column),
            tat_column: Cow::Borrowed(tat_column),
        }
    }

    pub fn new(
        schema: Option<impl Into<Cow<'static, str>>>,
        table: impl Into<Cow<'static, str>>,
        key_column: impl Into<Cow<'static, str>>,
        tat_column: impl Into<Cow<'static, str>>,
    ) -> Option<Self> {
        let schema = schema.map(Into::into);
        let table = table.into();
        let key_column = key_column.into();
        let tat_column = tat_column.into();
        if schema.as_deref().is_none_or(Self::valid_ident)
            && Self::valid_ident(&table)
            && Self::valid_ident(&key_column)
            && Self::valid_ident(&tat_column)
        {
            Some(Self {
                schema,
                name: table,
                key_column,
                tat_column,
            })
        } else {
            None
        }
    }

    /// Returns true if `s` is a single valid SQL identifier: starts with an
    /// ASCII letter or `_`, followed by letters, digits, or `_`.
    pub const fn valid_ident(s: &str) -> bool {
        let bytes = s.as_bytes();
        if bytes.is_empty() {
            return false;
        }
        let mut i = 0;
        while i < bytes.len() {
            let c = bytes[i];
            if !(c.is_ascii_alphabetic() || c == b'_' || (i > 0 && c.is_ascii_digit())) {
                return false;
            }
            i += 1;
        }
        true
    }
}
