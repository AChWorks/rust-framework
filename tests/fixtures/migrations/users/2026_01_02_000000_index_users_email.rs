use laravel::db::{AnyConnection, Driver};

// PostgreSQL rejects `CONCURRENTLY` inside a transaction, so this proves the step runs without one...
pub async fn migrate(db: &AnyConnection) -> laravel::Result<()> {
    let sql = match db.driver() {
        Driver::Postgres => "CREATE INDEX CONCURRENTLY users_email_index ON users (email)",
        _ => "CREATE INDEX users_email_index ON users (email)",
    };
    db.query(sql).statement().await?;
    Ok(())
}
