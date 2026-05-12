use std::time::Duration;

use anyhow::{Context, Result};
use turso::{params_from_iter, Builder, Database, Value};

use crate::db::{DbEngine, Param};

pub async fn setup_turso(path: &str) -> Result<DbEngine> {
    let db =
        Builder::new_local(path).build().await.with_context(|| format!("failed to open turso database at {path}"))?;

    let conn = db.connect().context("failed to open turso connection")?;
    conn.busy_timeout(Duration::from_secs(30)).context("failed to set turso busy timeout")?;

    Ok(DbEngine::Turso(db))
}

pub async fn prepare_schema(db: &Database) -> Result<()> {
    let conn = db.connect().context("failed to open turso connection for schema")?;
    conn.busy_timeout(Duration::from_secs(30)).context("failed to set turso busy timeout")?;

    conn.execute("DROP TABLE IF EXISTS benchmark_items", ()).await.context("failed to drop turso table")?;

    conn.execute(
        "CREATE TABLE benchmark_items (
            id INTEGER PRIMARY KEY,
            stable_key INTEGER NOT NULL UNIQUE,
            payload TEXT NOT NULL,
            counter INTEGER NOT NULL
         )",
        (),
    )
    .await
    .context("failed to create turso table")?;

    Ok(())
}

pub async fn execute(db: &Database, sql: &str, params: &[Param]) -> Result<()> {
    let conn = db.connect().context("failed to open turso connection for execute")?;
    conn.busy_timeout(Duration::from_secs(30)).context("failed to set turso busy timeout")?;

    let values = params
        .iter()
        .map(|param| match param {
            Param::I64(v) => Value::from(*v),
            Param::Str(v) => Value::from(v.clone()),
        })
        .collect::<Vec<_>>();

    conn.execute(sql, params_from_iter(values))
        .await
        .with_context(|| format!("failed turso execution for statement: {sql}"))?;
    Ok(())
}

pub async fn fetch_counter(db: &Database, stable_key: i64) -> Result<i64> {
    let conn = db.connect().context("failed to open turso connection for fetch")?;
    conn.busy_timeout(Duration::from_secs(30)).context("failed to set turso busy timeout")?;

    let mut rows = conn
        .query("SELECT counter FROM benchmark_items WHERE stable_key = ?", [stable_key])
        .await
        .with_context(|| format!("failed to fetch turso counter for stable_key {stable_key}"))?;

    let row = rows.next().await.context("failed while iterating turso rows")?.context("missing turso counter row")?;

    row.get::<i64>(0).context("failed to decode turso counter")
}
