//! Creates a PostgreSQL or MySQL database that doesn't exist yet, for `migrate` and
//! `migrate:fresh`.

use std::path::Path;

use crate::config::database::{ConnectionConfig, Host, Source};
use crate::db::backend::Sealed as _;
use crate::db::sqlx::{self, AssertSqlSafe};
use crate::db::{AnyConnection, DatabaseManager, Driver};
use crate::{Error, Result};

/// A PostgreSQL or MySQL database that a connection names but that doesn't exist, with what
/// [`create`](Self::create) needs to create it.
#[derive(Debug)]
pub struct MissingDatabase {
    /// The database's name.
    pub name: String,
    driver: Driver,
    /// The same server and credentials, connecting to a database that always exists.
    server: ConnectionConfig,
}

impl MissingDatabase {
    /// The connection's database, when `error` says it doesn't exist. Other errors return `None`.
    pub(super) fn from_error(connection: &AnyConnection, error: &Error) -> Result<Option<Self>> {
        let error = error
            .downcast_ref::<sqlx::Error>()
            .and_then(sqlx::Error::as_database_error);
        let missing = match connection.driver() {
            #[cfg(feature = "database-postgres")]
            Driver::Postgres => error
                .and_then(|error| error.try_downcast_ref::<sqlx::postgres::PgDatabaseError>())
                .is_some_and(|error| error.code() == "3D000"),
            #[cfg(feature = "database-mysql")]
            Driver::MySql | Driver::MariaDb => error
                .and_then(|error| error.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                .is_some_and(|error| error.number() == 1049),
            _ => false,
        };
        if !missing {
            return Ok(None);
        }

        // The writer's URL, or a test's own database, replaces the source. The writer's addresses stay...
        let source = connection.writer_source();
        let mut server = connection.configuration().clone();
        if let Some(write) = server.write.as_mut() {
            write.hosts.retain(|host| matches!(host, Host::Address(_)));
        }
        server.read = None;
        server.init_sql.clear();
        server.max_connections = 1;

        let (name, source) = match connection.driver() {
            #[cfg(feature = "database-postgres")]
            Driver::Postgres => {
                let options = sqlx::Postgres::options(&source, Path::new(""), None)?;
                let name = database_name(options.get_database())?;
                (name, Source::Postgres(options.database("postgres")))
            }
            #[cfg(feature = "database-mysql")]
            Driver::MySql | Driver::MariaDb => {
                let options = sqlx::MySql::options(&source, Path::new(""), None)?;
                let name = database_name(options.get_database())?;
                // Every MySQL and MariaDB account can open `information_schema`...
                (name, Source::MySql(options.database("information_schema")))
            }
            _ => unreachable!("only PostgreSQL and MySQL report a missing database"),
        };
        server.source = source;

        Ok(Some(Self {
            name,
            driver: connection.driver(),
            server,
        }))
    }

    /// Create the database on its server.
    pub async fn create(self, manager: &DatabaseManager) -> Result<()> {
        let sql = match self.driver {
            Driver::Postgres => format!("CREATE DATABASE \"{}\"", self.name.replace('"', "\"\"")),
            Driver::MySql | Driver::MariaDb => {
                format!("CREATE DATABASE IF NOT EXISTS `{}`", self.name.replace('`', "``"))
            }
            Driver::Sqlite => unreachable!("only PostgreSQL and MySQL databases are created"),
        };
        let server = manager.connect(self.server)?;
        let created = server.query(AssertSqlSafe(sql)).statement().await.map(drop);
        server.close().await;
        created
    }
}

fn database_name(name: Option<&str>) -> Result<String> {
    name.map(str::to_owned)
        .ok_or_else(|| crate::error::fail("the database connection doesn't name a database to create"))
}
