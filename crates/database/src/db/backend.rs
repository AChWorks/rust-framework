use sqlx::Database;

use super::Driver;
use crate::Result;
use crate::config::database::Source;

pub(super) use self::private::Sealed;

/// A `SQLx` backend that [`Connection`](super::Connection) supports: `sqlx::Postgres`,
/// `sqlx::MySql`, or `sqlx::Sqlite`, each behind its `database-*` Cargo feature.
///
/// The trait is sealed, so applications can't implement it.
pub trait Backend:
    Database<Connection: Sync, Arguments: Clone> + sqlx::database::HasStatementCache + Sync + private::Sealed
{
    #[doc(hidden)]
    #[must_use]
    fn accepts(source: &Source) -> bool {
        Self::native(source).is_some() || matches!(source, Source::Url(url) if has_scheme(url, Self::URL_SCHEMES))
    }
    #[doc(hidden)]
    fn last_insert_id(_: &Self::QueryResult) -> Result<Option<i64>> {
        Ok(None)
    }
}

mod private {
    use std::path::Path;

    use futures_util::future::BoxFuture;
    use sqlx::Database;

    #[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
    use super::host_and_port;
    #[cfg(feature = "database-sqlite")]
    use super::sqlite_url_options;
    use super::{Backend, Driver, connect_options};
    use crate::config::database::Source;
    use crate::db::connection::Side;
    use crate::db::pools::Lease;
    use crate::db::query::{Operation, Outcome};
    use crate::db::{Connection, Query, Transaction};
    use crate::{Error, Result};

    /// Seals [`Backend`], and holds the methods only this crate calls, which `laravel` can't export.
    pub trait Sealed: Database<Connection: Sync, Arguments: Clone> {
        /// The backend's dialect. MariaDB shares the MySQL backend, so a connection's `driver` tells the two apart.
        const DRIVER: Driver;
        const INSERT_ID_FROM_RESULT: bool = false;

        fn initialize<'c>(
            connection: &'c mut Self::Connection,
            statements: &'c [sqlx::SqlStr],
        ) -> BoxFuture<'c, sqlx::Result<()>>;

        fn native(source: &Source) -> Option<&<Self::Connection as sqlx::Connection>::Options>;

        fn options(
            source: &Source,
            base_path: &Path,
            host: Option<&str>,
        ) -> Result<<Self::Connection as sqlx::Connection>::Options>;

        fn rows_affected(result: &Self::QueryResult) -> u64;

        fn retryable(error: &Error) -> bool;

        #[must_use]
        fn invalidates_transaction(_: &Error) -> bool {
            false
        }

        #[must_use]
        fn aborts_transaction_scope(_: &Error) -> bool {
            false
        }

        /// Run a query. Each backend's implementation is concrete, so this crate compiles the pool and
        /// connection code a query reaches once per backend, rather than every crate that runs a query
        /// compiling its own copy.
        fn run_operation<'c>(query: Query<'c, Self>, operation: Operation) -> BoxFuture<'c, Result<Outcome<Self>>>
        where
            Self: Backend;

        /// Acquire a pooled connection, compiled in this crate once per backend like [`Self::run_operation`].
        fn acquire_from<'a>(connection: &'a Connection<Self>, side: Side<'a>) -> BoxFuture<'a, Result<Lease<Self>>>
        where
            Self: Backend;

        /// Begin a transaction, compiled in this crate once per backend like [`Self::run_operation`].
        fn begin_root(connection: &Connection<Self>) -> BoxFuture<'_, Result<Transaction<'static, Self>>>
        where
            Self: Backend;

        /// Begin a savepoint inside `transaction`.
        fn begin_savepoint<'t>(
            transaction: &'t mut Transaction<'_, Self>,
        ) -> BoxFuture<'t, Result<Transaction<'t, Self>>>
        where
            Self: Backend;

        /// Commit `transaction` or release its savepoint.
        fn commit_level(transaction: Transaction<'_, Self>) -> BoxFuture<'_, Result<()>>
        where
            Self: Backend;

        /// Roll back `transaction` after `error`, which ended its closure, when there is one.
        fn roll_back_level<'a>(
            transaction: Transaction<'a, Self>,
            error: Option<&'a Error>,
        ) -> BoxFuture<'a, Result<()>>
        where
            Self: Backend;
    }

    macro_rules! sealed_methods {
        () => {
            fn initialize<'c>(
                connection: &'c mut Self::Connection,
                statements: &'c [sqlx::SqlStr],
            ) -> BoxFuture<'c, sqlx::Result<()>> {
                Box::pin(async move {
                    for statement in statements {
                        sqlx::raw_sql(statement.clone()).execute(&mut *connection).await?;
                    }
                    Ok(())
                })
            }

            fn rows_affected(result: &Self::QueryResult) -> u64 {
                result.rows_affected()
            }

            fn run_operation<'c>(query: Query<'c, Self>, operation: Operation) -> BoxFuture<'c, Result<Outcome<Self>>> {
                Box::pin(query.run_operation(operation))
            }

            fn acquire_from<'a>(
                connection: &'a Connection<Self>,
                side: Side<'a>,
            ) -> BoxFuture<'a, Result<Lease<Self>>> {
                Box::pin(connection.acquire_from_pools(side))
            }

            fn begin_root(connection: &Connection<Self>) -> BoxFuture<'_, Result<Transaction<'static, Self>>> {
                Box::pin(connection.begin_transaction())
            }

            fn begin_savepoint<'t>(
                transaction: &'t mut Transaction<'_, Self>,
            ) -> BoxFuture<'t, Result<Transaction<'t, Self>>> {
                Box::pin(transaction.begin_level())
            }

            fn commit_level(transaction: Transaction<'_, Self>) -> BoxFuture<'_, Result<()>> {
                Box::pin(transaction.commit_level())
            }

            fn roll_back_level<'a>(
                transaction: Transaction<'a, Self>,
                error: Option<&'a Error>,
            ) -> BoxFuture<'a, Result<()>> {
                Box::pin(transaction.roll_back(error))
            }
        };
    }

    fn database_error<E: sqlx::error::DatabaseError + 'static>(error: &Error) -> Option<&E> {
        error
            .downcast_ref::<sqlx::Error>()
            .and_then(sqlx::Error::as_database_error)
            .and_then(|error| error.try_downcast_ref::<E>())
    }

    #[cfg(feature = "database-postgres")]
    impl Sealed for sqlx::Postgres {
        const DRIVER: Driver = Driver::Postgres;

        sealed_methods!();

        fn native(source: &Source) -> Option<&sqlx::postgres::PgConnectOptions> {
            match source {
                Source::Postgres(options) => Some(options),
                _ => None,
            }
        }

        fn options(source: &Source, _: &Path, host: Option<&str>) -> Result<sqlx::postgres::PgConnectOptions> {
            let options = connect_options::<Self>(source)?;
            let Some(address) = host else {
                return Ok(options);
            };
            Ok(match host_and_port(address)? {
                (host, Some(port)) => options.host(host).port(port),
                (host, None) => options.host(host),
            })
        }

        fn retryable(error: &Error) -> bool {
            database_error::<sqlx::postgres::PgDatabaseError>(error)
                .is_some_and(|error| matches!(error.code(), "40001" | "40P01"))
        }

        fn aborts_transaction_scope(error: &Error) -> bool {
            error
                .downcast_ref::<sqlx::Error>()
                .and_then(sqlx::Error::as_database_error)
                .is_some()
        }
    }

    #[cfg(feature = "database-mysql")]
    impl Sealed for sqlx::MySql {
        const DRIVER: Driver = Driver::MySql;
        const INSERT_ID_FROM_RESULT: bool = true;

        sealed_methods!();

        fn native(source: &Source) -> Option<&sqlx::mysql::MySqlConnectOptions> {
            match source {
                Source::MySql(options) | Source::MariaDb(options) => Some(options),
                _ => None,
            }
        }

        fn options(source: &Source, _: &Path, host: Option<&str>) -> Result<sqlx::mysql::MySqlConnectOptions> {
            let options = connect_options::<Self>(source)?;
            let Some(address) = host else {
                return Ok(options);
            };
            Ok(match host_and_port(address)? {
                (host, Some(port)) => options.host(host).port(port),
                (host, None) => options.host(host),
            })
        }

        fn retryable(error: &Error) -> bool {
            database_error::<sqlx::mysql::MySqlDatabaseError>(error)
                .is_some_and(|error| matches!(error.number(), 1020 | 1205 | 1213))
        }

        fn invalidates_transaction(error: &Error) -> bool {
            database_error::<sqlx::mysql::MySqlDatabaseError>(error)
                .is_some_and(|error| matches!(error.number(), 1020 | 1213))
        }
    }

    #[cfg(feature = "database-sqlite")]
    impl Sealed for sqlx::Sqlite {
        const DRIVER: Driver = Driver::Sqlite;

        sealed_methods!();

        fn native(source: &Source) -> Option<&sqlx::sqlite::SqliteConnectOptions> {
            match source {
                Source::Sqlite(options) => Some(options),
                _ => None,
            }
        }

        fn options(
            source: &Source,
            base_path: &Path,
            host: Option<&str>,
        ) -> Result<sqlx::sqlite::SqliteConnectOptions> {
            if host.is_some() {
                return Err(crate::error::fail("SQLite doesn't support database host overrides"));
            }
            let options = match source {
                Source::Url(url) => sqlite_url_options(url)?,
                native => connect_options::<Self>(native)?,
            };
            let path = options.get_filename();
            if path == Path::new(":memory:") || path.is_absolute() {
                return Ok(options);
            }

            let path = base_path.join(path);
            Ok(options.filename(path))
        }

        fn retryable(error: &Error) -> bool {
            database_error::<sqlx::sqlite::SqliteError>(error)
                .and_then(sqlx::error::DatabaseError::code)
                .and_then(|code| code.parse::<u32>().ok())
                .is_some_and(|code| matches!(code & 0xff, 5 | 6))
        }
    }
}

fn has_scheme(url: &str, schemes: &[&str]) -> bool {
    url.split_once(':').is_some_and(|(scheme, _)| schemes.contains(&scheme))
}

/// Splits an address such as `replica-1:5432` or `[::1]:5432` into its host and port. An address
/// without a port, including a bare IPv6 address, keeps the source's port.
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
fn host_and_port(address: &str) -> Result<(&str, Option<u16>)> {
    let (host, port) = match address.strip_prefix('[').and_then(|rest| rest.split_once(']')) {
        Some((host, "")) => (host, None),
        Some((host, rest)) => (host, Some(rest.strip_prefix(':').unwrap_or(rest))),
        None => match address.split_once(':') {
            Some((host, port)) if !port.contains(':') => (host, Some(port)),
            _ => (address, None),
        },
    };
    let port = port
        .map(|port| {
            port.parse()
                .map_err(|_| crate::error::fail(format!("the database host `{address}` has an invalid port")))
        })
        .transpose()?;

    Ok((host, port))
}

fn connect_options<DB: Backend>(source: &Source) -> Result<<DB::Connection as sqlx::Connection>::Options> {
    match source {
        Source::Url(url) => Ok(url.parse()?),
        native => DB::native(native)
            .cloned()
            .ok_or_else(|| crate::error::fail(format!("database options don't use {}", DB::NAME))),
    }
}

#[cfg(feature = "database-postgres")]
impl Backend for sqlx::Postgres {}

#[cfg(feature = "database-mysql")]
impl Backend for sqlx::MySql {
    fn last_insert_id(result: &Self::QueryResult) -> Result<Option<i64>> {
        match result.last_insert_id() {
            0 => Ok(None),
            id => i64::try_from(id).map(Some).map_err(Into::into),
        }
    }
}

#[cfg(feature = "database-sqlite")]
impl Backend for sqlx::Sqlite {
    fn last_insert_id(result: &Self::QueryResult) -> Result<Option<i64>> {
        Ok(Some(result.last_insert_rowid()))
    }
}

/// Parses a SQLite URL, applying the `journal_mode`, `synchronous`, and `busy_timeout` (in
/// milliseconds) query options that `SQLx`'s URL parser doesn't accept.
#[cfg(feature = "database-sqlite")]
fn sqlite_url_options(url: &str) -> Result<sqlx::sqlite::SqliteConnectOptions> {
    const PRAGMAS: [&str; 3] = ["journal_mode", "synchronous", "busy_timeout"];

    let Some((database, query)) = url.split_once('?') else {
        return Ok(url.parse()?);
    };
    let (pragmas, rest): (Vec<_>, Vec<_>) =
        url::form_urlencoded::parse(query.as_bytes()).partition(|(key, _)| PRAGMAS.contains(&&**key));
    if pragmas.is_empty() {
        return Ok(url.parse()?);
    }

    let mut url = database.to_owned();
    if !rest.is_empty() {
        url.push('?');
        url.push_str(
            &url::form_urlencoded::Serializer::new(String::new())
                .extend_pairs(rest)
                .finish(),
        );
    }
    let mut options: sqlx::sqlite::SqliteConnectOptions = url.parse()?;
    for (key, value) in pragmas {
        options = match &*key {
            "journal_mode" => options.journal_mode(value.parse()?),
            "synchronous" => options.synchronous(value.parse()?),
            _ => {
                let millis = value
                    .parse()
                    .map_err(|_| crate::error::fail(format!("unknown value {value:?} for `busy_timeout`")))?;
                options.busy_timeout(std::time::Duration::from_millis(millis))
            }
        };
    }

    Ok(options)
}

#[cfg(all(test, feature = "database-sqlite"))]
mod tests {
    use std::path::Path;

    use sqlx::ConnectOptions as _;
    use sqlx::Sqlite;
    use sqlx::sqlite::SqliteConnectOptions;

    use super::Sealed as _;
    use crate::config::database::ConnectionConfig;

    #[test]
    fn sqlite_paths_are_relative_to_base_and_hosts_are_rejected() -> crate::Result<()> {
        let config = ConnectionConfig::sqlite(SqliteConnectOptions::new().filename("app.sqlite"));
        let options = Sqlite::options(&config.source, Path::new("/application"), None)?;
        assert_eq!(options.get_filename(), Path::new("/application/app.sqlite"));
        assert!(Sqlite::options(&config.source, Path::new("/application"), Some("host")).is_err());

        let memory = Sqlite::options(
            &ConnectionConfig::new("sqlite://?mode=memory&cache=shared&synchronous=off").source,
            Path::new("/"),
            None,
        )?
        .to_url_lossy();
        assert!(memory.as_str().contains("mode=memory"), "{memory}");
        assert!(memory.as_str().contains("cache=shared"), "{memory}");
        Ok(())
    }

    #[cfg(feature = "database-postgres")]
    #[test]
    fn postgres_native_options_inherit_everything_except_host() -> crate::Result<()> {
        use sqlx::postgres::PgConnectOptions;

        let config = ConnectionConfig::postgres(
            PgConnectOptions::new()
                .host("primary")
                .port(5433)
                .username("user")
                .password("secret")
                .database("app"),
        );
        let options = sqlx::Postgres::options(&config.source, Path::new("/"), Some("replica"))?;
        assert_eq!(options.get_host(), "replica");
        assert_eq!(options.get_port(), 5433);
        assert_eq!(options.get_username(), "user");
        assert_eq!(options.get_database(), Some("app"));
        let options = sqlx::Postgres::options(&config.source, Path::new("/"), Some("replica:6432"))?;
        assert_eq!((options.get_host(), options.get_port()), ("replica", 6432));
        let options = sqlx::Postgres::options(&config.source, Path::new("/"), Some("[::1]:6432"))?;
        assert_eq!((options.get_host(), options.get_port()), ("::1", 6432));
        let options = sqlx::Postgres::options(&config.source, Path::new("/"), Some("[::1]"))?;
        assert_eq!((options.get_host(), options.get_port()), ("::1", 5433));
        let error = sqlx::Postgres::options(&config.source, Path::new("/"), Some("replica:pg")).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("the database host `replica:pg` has an invalid port")
        );
        assert!(Sqlite::options(&config.source, Path::new("/"), None).is_err());
        assert!(!format!("{config:?}").contains("secret"));
        Ok(())
    }

    #[cfg(feature = "database-mysql")]
    #[test]
    fn mysql_native_options_inherit_everything_except_host() -> crate::Result<()> {
        use sqlx::mysql::MySqlConnectOptions;

        let config = ConnectionConfig::mysql(
            MySqlConnectOptions::new()
                .host("primary")
                .port(3307)
                .username("user")
                .password("secret")
                .database("app"),
        );
        let options = sqlx::MySql::options(&config.source, Path::new("/"), Some("replica"))?;
        assert_eq!(options.get_host(), "replica");
        assert_eq!(options.get_port(), 3307);
        let options = sqlx::MySql::options(&config.source, Path::new("/"), Some("replica:3308"))?;
        assert_eq!((options.get_host(), options.get_port()), ("replica", 3308));
        assert_eq!(options.get_username(), "user");
        assert_eq!(options.get_database(), Some("app"));
        assert!(Sqlite::options(&config.source, Path::new("/"), None).is_err());
        assert!(!format!("{config:?}").contains("secret"));
        Ok(())
    }
}
