//! Thin internal database driver layer over `tokio-postgres`, `mysql_async`, and `rusqlite`.

pub(crate) mod error;
#[cfg(feature = "database-mysql")]
pub(crate) mod mysql;
pub(crate) mod options;
#[cfg(feature = "database-postgres")]
pub(crate) mod postgres;
#[cfg(feature = "database-sqlite")]
pub(crate) mod sqlite;
#[cfg(feature = "database-postgres")]
pub(crate) mod tls;

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
use std::collections::HashMap;
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
use std::hash::Hash;

use futures_util::future::BoxFuture;
use futures_util::stream::BoxStream;

use crate::db::Value;

pub use self::error::{DatabaseError, ErrorKind, ServerError};
pub(crate) use self::options::DriverOptions;

/// The result of a non-returning statement (`INSERT`, `UPDATE`, `DELETE`, DDL).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct DriverResult {
    pub rows_affected: u64,
    pub last_insert_id: Option<LastInsertId>,
}

pub(crate) type DriverResultSet = (Vec<DriverRow>, DriverResult);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LastInsertId {
    #[cfg(feature = "database-sqlite")]
    Signed(i64),
    #[cfg(feature = "database-mysql")]
    Unsigned(u64),
}

/// Wire parameter kind used as part of the prepared-statement cache key alongside SQL text, so the
/// same SQL executed with different parameter types never collides on a mismatched prepared statement.
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(crate) enum ParamKind {
    Null,
    Bool,
    I16,
    I32,
    I64,
    U64,
    F32,
    F64,
    Text,
    Binary,
    Date,
    Time,
    DateTime,
    Timestamp,
    Decimal,
    Json,
    Uuid,
    Vector,
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
impl ParamKind {
    pub(crate) fn of(value: &Value<'_>) -> Self {
        match value {
            Value::Boolean(Some(_)) => Self::Bool,
            Value::SmallInteger(Some(_)) => Self::I16,
            Value::Integer(Some(_)) => Self::I32,
            Value::BigInteger(Some(_)) => Self::I64,
            Value::UnsignedInteger(Some(_)) => Self::U64,
            Value::Real(Some(_)) => Self::F32,
            Value::Double(Some(_)) => Self::F64,
            Value::Text(Some(_)) | Value::Ulid(Some(_)) => Self::Text,
            Value::Binary(Some(_)) => Self::Binary,
            Value::Date(Some(_)) => Self::Date,
            Value::Time(Some(_)) => Self::Time,
            Value::DateTime(Some(_)) => Self::DateTime,
            Value::Timestamp(Some(_)) => Self::Timestamp,
            Value::Decimal(Some(_)) => Self::Decimal,
            Value::Json(Some(_)) => Self::Json,
            Value::Uuid(Some(_)) => Self::Uuid,
            Value::Vector(Some(_)) => Self::Vector,
            _ => Self::Null,
        }
    }
}

/// Small bounded LRU cache keyed by `(sql, param_kinds)`.
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
pub(crate) struct StatementCache<T> {
    capacity: usize,
    clock: u64,
    entries: HashMap<(String, Vec<ParamKind>), (T, u64)>,
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
impl<T> StatementCache<T> {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            clock: 0,
            entries: HashMap::new(),
        }
    }

    pub(crate) const fn is_enabled(&self) -> bool {
        self.capacity > 0
    }

    pub(crate) fn get(&mut self, key: &(String, Vec<ParamKind>)) -> Option<&T> {
        let entry = self.entries.get_mut(key)?;
        self.clock = self.clock.wrapping_add(1);
        entry.1 = self.clock;
        Some(&entry.0)
    }

    pub(crate) fn insert(&mut self, key: (String, Vec<ParamKind>), value: T) -> Option<T> {
        if self.capacity == 0 {
            return Some(value);
        }
        let evicted = if self.entries.len() >= self.capacity && !self.entries.contains_key(&key) {
            self.entries
                .iter()
                .min_by_key(|(_, (_, tick))| *tick)
                .map(|(k, _)| k.clone())
                .and_then(|oldest| self.entries.remove(&oldest).map(|(v, _)| v))
        } else {
            None
        };
        self.clock = self.clock.wrapping_add(1);
        self.entries.insert(key, (value, self.clock));
        evicted
    }

    #[cfg(feature = "database-postgres")]
    pub(crate) fn remove(&mut self, key: &(String, Vec<ParamKind>)) -> Option<T> {
        self.entries.remove(key).map(|(v, _)| v)
    }
}

/// A driver-specific row wrapped by the public [`Row`](crate::db::Row).
#[derive(Debug)]
pub(crate) enum DriverRow {
    #[cfg(feature = "database-postgres")]
    Postgres(postgres::PgRow),
    #[cfg(feature = "database-mysql")]
    MySql(mysql::MySqlRow),
    #[cfg(feature = "database-sqlite")]
    Sqlite(sqlite::SqliteRow),
}

/// A live physical connection to one enabled backend.
pub(crate) enum DriverConn {
    #[cfg(feature = "database-postgres")]
    Postgres(postgres::PgConn),
    #[cfg(feature = "database-mysql")]
    MySql(mysql::MySqlConn),
    #[cfg(feature = "database-sqlite")]
    Sqlite(sqlite::SqliteConn),
}

impl DriverConn {
    pub(crate) fn connect(
        options: &DriverOptions,
        deadline: tokio::time::Instant,
    ) -> BoxFuture<'static, Result<Self, DatabaseError>> {
        let options = options.clone();
        Box::pin(async move {
            match options {
                #[cfg(feature = "database-postgres")]
                DriverOptions::Postgres(options) => {
                    postgres::PgConn::connect(&options, deadline).await.map(Self::Postgres)
                }
                #[cfg(feature = "database-mysql")]
                DriverOptions::MySql { options, .. } => {
                    mysql::MySqlConn::connect(&options, deadline).await.map(Self::MySql)
                }
                #[cfg(feature = "database-sqlite")]
                DriverOptions::Sqlite(options) => {
                    sqlite::SqliteConn::connect(&options, deadline).await.map(Self::Sqlite)
                }
            }
        })
    }

    pub(crate) fn is_closed(&self) -> bool {
        match self {
            #[cfg(feature = "database-postgres")]
            Self::Postgres(conn) => conn.is_closed(),
            #[cfg(feature = "database-mysql")]
            Self::MySql(conn) => conn.is_closed(),
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(conn) => conn.is_closed(),
        }
    }

    pub(crate) fn ping(&mut self) -> BoxFuture<'_, Result<(), DatabaseError>> {
        Box::pin(async move {
            match self {
                #[cfg(feature = "database-postgres")]
                Self::Postgres(conn) => conn.ping().await,
                #[cfg(feature = "database-mysql")]
                Self::MySql(conn) => conn.ping().await,
                #[cfg(feature = "database-sqlite")]
                Self::Sqlite(conn) => conn.ping().await,
            }
        })
    }

    pub(crate) fn close(self) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            match self {
                #[cfg(feature = "database-postgres")]
                Self::Postgres(conn) => conn.close().await,
                #[cfg(feature = "database-mysql")]
                Self::MySql(conn) => conn.close().await,
                #[cfg(feature = "database-sqlite")]
                Self::Sqlite(conn) => conn.close().await,
            }
        })
    }

    pub(crate) fn execute_simple<'a>(&'a mut self, sql: &'a str) -> BoxFuture<'a, Result<DriverResult, DatabaseError>> {
        Box::pin(async move {
            match self {
                #[cfg(feature = "database-postgres")]
                Self::Postgres(conn) => conn.execute_simple(sql).await,
                #[cfg(feature = "database-mysql")]
                Self::MySql(conn) => conn.execute_simple(sql).await,
                #[cfg(feature = "database-sqlite")]
                Self::Sqlite(conn) => conn.execute_simple(sql).await,
            }
        })
    }

    pub(crate) fn query_all<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Value<'static>],
        time_precision: u8,
        persistent: bool,
        in_transaction: bool,
    ) -> BoxFuture<'a, Result<Vec<DriverRow>, DatabaseError>> {
        Box::pin(async move {
            let _ = in_transaction;
            match self {
                #[cfg(feature = "database-postgres")]
                Self::Postgres(conn) => conn
                    .query_all(sql, params, time_precision, persistent, in_transaction)
                    .await
                    .map(|rows| rows.into_iter().map(DriverRow::Postgres).collect()),
                #[cfg(feature = "database-mysql")]
                Self::MySql(conn) => conn
                    .query_all(sql, params, time_precision, persistent)
                    .await
                    .map(|rows| rows.into_iter().map(DriverRow::MySql).collect()),
                #[cfg(feature = "database-sqlite")]
                Self::Sqlite(conn) => conn
                    .query_all(sql, params, time_precision, persistent)
                    .await
                    .map(|rows| rows.into_iter().map(DriverRow::Sqlite).collect()),
            }
        })
    }

    pub(crate) fn query_one<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Value<'static>],
        time_precision: u8,
        persistent: bool,
        in_transaction: bool,
    ) -> BoxFuture<'a, Result<Option<DriverRow>, DatabaseError>> {
        Box::pin(async move {
            let _ = in_transaction;
            match self {
                #[cfg(feature = "database-postgres")]
                Self::Postgres(conn) => conn
                    .query_one(sql, params, time_precision, persistent, in_transaction)
                    .await
                    .map(|row| row.map(DriverRow::Postgres)),
                #[cfg(feature = "database-mysql")]
                Self::MySql(conn) => conn
                    .query_one(sql, params, time_precision, persistent)
                    .await
                    .map(|row| row.map(DriverRow::MySql)),
                #[cfg(feature = "database-sqlite")]
                Self::Sqlite(conn) => conn
                    .query_one(sql, params, time_precision, persistent)
                    .await
                    .map(|row| row.map(DriverRow::Sqlite)),
            }
        })
    }

    pub(crate) fn execute<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Value<'static>],
        time_precision: u8,
        persistent: bool,
        in_transaction: bool,
    ) -> BoxFuture<'a, Result<DriverResult, DatabaseError>> {
        Box::pin(async move {
            let _ = in_transaction;
            match self {
                #[cfg(feature = "database-postgres")]
                Self::Postgres(conn) => {
                    conn.execute(sql, params, time_precision, persistent, in_transaction)
                        .await
                }
                #[cfg(feature = "database-mysql")]
                Self::MySql(conn) => conn.execute(sql, params, time_precision, persistent).await,
                #[cfg(feature = "database-sqlite")]
                Self::Sqlite(conn) => conn.execute(sql, params, time_precision, persistent).await,
            }
        })
    }

    pub(crate) fn returning<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Value<'static>],
        time_precision: u8,
        limit: usize,
        in_transaction: bool,
    ) -> BoxFuture<'a, Result<(Vec<DriverRow>, bool), DatabaseError>> {
        Box::pin(async move {
            let _ = in_transaction;
            match self {
                #[cfg(feature = "database-postgres")]
                Self::Postgres(conn) => conn
                    .returning(sql, params, time_precision, limit, in_transaction)
                    .await
                    .map(|(rows, modified)| (rows.into_iter().map(DriverRow::Postgres).collect(), modified)),
                #[cfg(feature = "database-mysql")]
                Self::MySql(conn) => conn
                    .returning(sql, params, time_precision, limit)
                    .await
                    .map(|(rows, modified)| (rows.into_iter().map(DriverRow::MySql).collect(), modified)),
                #[cfg(feature = "database-sqlite")]
                Self::Sqlite(conn) => conn
                    .returning(sql, params, time_precision, limit)
                    .await
                    .map(|(rows, modified)| (rows.into_iter().map(DriverRow::Sqlite).collect(), modified)),
            }
        })
    }

    pub(crate) fn query_result_sets<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Value<'static>],
        time_precision: u8,
        in_transaction: bool,
    ) -> BoxFuture<'a, Result<Vec<DriverResultSet>, DatabaseError>> {
        Box::pin(async move {
            let _ = in_transaction;
            match self {
                #[cfg(feature = "database-postgres")]
                Self::Postgres(conn) => conn
                    .query_result_sets(sql, params, time_precision, in_transaction)
                    .await
                    .map(|sets| {
                        sets.into_iter()
                            .map(|(rows, res)| (rows.into_iter().map(DriverRow::Postgres).collect(), res))
                            .collect()
                    }),
                #[cfg(feature = "database-mysql")]
                Self::MySql(conn) => conn.query_result_sets(sql, params, time_precision).await.map(|sets| {
                    sets.into_iter()
                        .map(|(rows, res)| (rows.into_iter().map(DriverRow::MySql).collect(), res))
                        .collect()
                }),
                #[cfg(feature = "database-sqlite")]
                Self::Sqlite(conn) => conn.query_result_sets(sql, params, time_precision).await.map(|sets| {
                    sets.into_iter()
                        .map(|(rows, res)| (rows.into_iter().map(DriverRow::Sqlite).collect(), res))
                        .collect()
                }),
            }
        })
    }

    pub(crate) fn column_names<'a>(&'a mut self, sql: &'a str) -> BoxFuture<'a, Result<Vec<String>, DatabaseError>> {
        Box::pin(async move {
            match self {
                #[cfg(feature = "database-postgres")]
                Self::Postgres(conn) => conn.column_names(sql).await,
                #[cfg(feature = "database-mysql")]
                Self::MySql(conn) => conn.column_names(sql).await,
                #[cfg(feature = "database-sqlite")]
                Self::Sqlite(conn) => conn.column_names(sql).await,
            }
        })
    }

    pub(crate) fn query_stream<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Value<'static>],
        time_precision: u8,
        in_transaction: bool,
    ) -> BoxFuture<'a, Result<BoxStream<'a, Result<DriverRow, DatabaseError>>, DatabaseError>> {
        Box::pin(async move {
            let _ = in_transaction;
            match self {
                #[cfg(feature = "database-postgres")]
                Self::Postgres(conn) => conn.query_stream(sql, params, time_precision, in_transaction).await,
                #[cfg(feature = "database-mysql")]
                Self::MySql(conn) => conn.query_stream(sql, params, time_precision).await,
                #[cfg(feature = "database-sqlite")]
                Self::Sqlite(conn) => conn.query_stream(sql, params, time_precision).await,
            }
        })
    }
}
