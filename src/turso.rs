use std::time::Duration;

use anyhow::{Context, Result};
use tokio::time::sleep;
use turso::{params_from_iter, Builder, Database, Value};

use crate::db::{DbEngine, Param};

const BUSY_TIMEOUT_SECS: u64 = 30;
const MAX_WRITE_RETRIES: usize = 8;

pub async fn setup_turso(path: &str) -> Result<DbEngine> {
    let db =
        Builder::new_local(path).build().await.with_context(|| format!("failed to open turso database at {path}"))?;

    let conn = db.connect().context("failed to open turso connection")?;
    conn.busy_timeout(Duration::from_secs(BUSY_TIMEOUT_SECS)).context("failed to set turso busy timeout")?;

    let mut rows =
        conn.query("PRAGMA journal_mode = mvcc", ()).await.context("failed to set turso journal_mode to mvcc")?;
    let _ = rows.next().await.context("failed while reading turso journal_mode pragma result")?;

    Ok(DbEngine::Turso(db))
}

pub async fn prepare_schema(db: &Database) -> Result<()> {
    let conn = db.connect().context("failed to open turso connection for schema")?;
    conn.busy_timeout(Duration::from_secs(BUSY_TIMEOUT_SECS)).context("failed to set turso busy timeout")?;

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
    let values = params
        .iter()
        .map(|param| match param {
            Param::I64(v) => Value::from(*v),
            Param::Str(v) => Value::from(v.clone()),
        })
        .collect::<Vec<_>>();

    execute_with_retry(db, sql, values).await?;
    Ok(())
}

pub async fn fetch_counter(db: &Database, stable_key: i64) -> Result<i64> {
    let conn = db.connect().context("failed to open turso connection for fetch")?;
    conn.busy_timeout(Duration::from_secs(BUSY_TIMEOUT_SECS)).context("failed to set turso busy timeout")?;

    let mut rows = conn
        .query("SELECT counter FROM benchmark_items WHERE stable_key = ?", [stable_key])
        .await
        .with_context(|| format!("failed to fetch turso counter for stable_key {stable_key}"))?;

    let row = rows.next().await.context("failed while iterating turso rows")?.context("missing turso counter row")?;

    row.get::<i64>(0).context("failed to decode turso counter")
}

async fn execute_with_retry(db: &Database, sql: &str, values: Vec<Value>) -> Result<()> {
    for attempt in 0..=MAX_WRITE_RETRIES {
        let conn = db.connect().context("failed to open turso connection for execute")?;
        conn.busy_timeout(Duration::from_secs(BUSY_TIMEOUT_SECS)).context("failed to set turso busy timeout")?;

        if let Err(err) = conn.execute("BEGIN CONCURRENT", ()).await {
            if attempt == MAX_WRITE_RETRIES || !is_busy_error(&err) {
                return Err(err).context("failed to begin turso concurrent transaction");
            }
            sleep(retry_delay(attempt)).await;
            continue;
        }

        let execute_result = conn.execute(sql, params_from_iter(values.clone())).await;
        if let Err(err) = execute_result {
            let _ = conn.execute("ROLLBACK", ()).await;
            if attempt == MAX_WRITE_RETRIES || !is_busy_error(&err) {
                return Err(err).with_context(|| format!("failed turso execution for statement: {sql}"));
            }
            sleep(retry_delay(attempt)).await;
            continue;
        }

        match conn.execute("COMMIT", ()).await {
            Ok(_) => return Ok(()),
            Err(err) => {
                let _ = conn.execute("ROLLBACK", ()).await;
                if attempt == MAX_WRITE_RETRIES || !is_busy_error(&err) {
                    return Err(err).context("failed to commit turso concurrent transaction");
                }
                sleep(retry_delay(attempt)).await;
            }
        }
    }

    anyhow::bail!("failed to execute turso statement after retries")
}

fn retry_delay(attempt: usize) -> Duration {
    let shift = u32::try_from(attempt).unwrap_or(0);
    let base_ms = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
    Duration::from_millis(base_ms.min(128))
}

fn is_busy_error(error: &turso::Error) -> bool {
    error.to_string().to_ascii_lowercase().contains("busy") || error.to_string().to_ascii_lowercase().contains("locked")
}
