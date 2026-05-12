use std::time::Duration;

use anyhow::{Context, Result};
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
use sqlx::{MySql, Pool};

use crate::{DbEngine, Param};

pub async fn setup_mysql(url: &str, concurrency: usize) -> Result<DbEngine> {
    let connect_options: MySqlConnectOptions = url.parse().with_context(|| format!("invalid mysql url: {url}"))?;

    let pool = MySqlPoolOptions::new()
        .max_connections((concurrency + 16) as u32)
        .acquire_timeout(Duration::from_secs(30))
        .connect_with(connect_options)
        .await
        .with_context(|| format!("failed to connect mysql at {url}"))?;

    Ok(DbEngine::MySql(pool))
}

pub async fn execute(pool: &Pool<MySql>, sql: &str, params: &[Param]) -> Result<()> {
    let mut q = sqlx::query(sql);
    for param in params {
        q = match param {
            Param::I64(v) => q.bind(*v),
            Param::Str(v) => q.bind(v),
        };
    }
    q.execute(pool).await?;
    Ok(())
}

pub async fn fetch_counter(pool: &Pool<MySql>, stable_key: i64) -> Result<i64> {
    let row = sqlx::query_scalar::<_, i64>("SELECT counter FROM benchmark_items WHERE stable_key = ?")
        .bind(stable_key)
        .fetch_one(pool)
        .await?;
    Ok(row)
}
