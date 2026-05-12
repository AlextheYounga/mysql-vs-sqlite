use std::time::Duration;

use anyhow::{Context, Result};
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
use sqlx::{MySql, Pool};

use crate::db::{DbEngine, Param};

pub async fn setup_mysql(url: &str, concurrency: usize) -> Result<DbEngine> {
    let connect_options: MySqlConnectOptions = url.parse().with_context(|| format!("invalid mysql url: {url}"))?;
    let max_connections = max_connections_for_mysql(concurrency)?;

    let pool = MySqlPoolOptions::new()
        .max_connections(max_connections)
        .acquire_timeout(Duration::from_secs(30))
        .connect_with(connect_options)
        .await
        .with_context(|| format!("failed to connect mysql at {url}"))?;

    Ok(DbEngine::MySql(pool))
}

fn max_connections_for_mysql(concurrency: usize) -> Result<u32> {
    // sqlx expects u32; convert explicitly so extremely large CLI values
    // fail fast with context instead of silently truncating.
    u32::try_from(concurrency + 16).context("mysql max_connections overflow")
}

pub async fn prepare_schema(pool: &Pool<MySql>) -> Result<()> {
    sqlx::query("DROP TABLE IF EXISTS benchmark_items").execute(pool).await.context("failed to drop mysql table")?;

    sqlx::query(
        "CREATE TABLE benchmark_items (
            id BIGINT PRIMARY KEY AUTO_INCREMENT,
            stable_key BIGINT NOT NULL UNIQUE,
            payload TEXT NOT NULL,
            counter BIGINT NOT NULL
         ) ENGINE=InnoDB",
    )
    .execute(pool)
    .await
    .context("failed to create mysql table")?;

    Ok(())
}

pub async fn execute(pool: &Pool<MySql>, sql: &str, params: &[Param]) -> Result<()> {
    let mut query = sqlx::query(sql);
    for param in params {
        query = match param {
            Param::I64(v) => query.bind(*v),
            Param::Str(v) => query.bind(v),
        };
    }
    query.execute(pool).await?;
    Ok(())
}

pub async fn fetch_counter(pool: &Pool<MySql>, stable_key: i64) -> Result<i64> {
    let row = sqlx::query_scalar::<_, i64>("SELECT counter FROM benchmark_items WHERE stable_key = ?")
        .bind(stable_key)
        .fetch_one(pool)
        .await?;
    Ok(row)
}
