use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};
use turso::{params_from_iter, Builder, Connection, Value};

use crate::db::{DbEngine, Param};

pub async fn setup_turso(path: &str) -> Result<DbEngine> {
    let db =
        Builder::new_local(path).build().await.with_context(|| format!("failed to open turso database at {path}"))?;
    let conn = db.connect().context("failed to open turso connection")?;
    conn.busy_timeout(Duration::from_secs(30)).context("failed to set turso busy timeout")?;
    Ok(DbEngine::Turso(conn))
}

pub async fn prepare_schema(conn: &Connection) -> Result<()> {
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

pub async fn execute(conn: &Connection, sql: &str, params: &[Param]) -> Result<()> {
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

pub async fn fetch_counter(conn: &Connection, stable_key: i64) -> Result<i64> {
    let mut rows = conn
        .query("SELECT counter FROM benchmark_items WHERE stable_key = ?", [stable_key])
        .await
        .with_context(|| format!("failed to fetch turso counter for stable_key {stable_key}"))?;

    let row = rows.next().await.context("failed while iterating turso rows")?.context("missing turso counter row")?;

    row.get::<i64>(0).context("failed to decode turso counter")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use anyhow::{Context, Result};
    use futures::future::join_all;
    use tokio::fs;

    use super::*;

    #[tokio::test]
    async fn turso_handles_concurrent_writes_and_reads() -> Result<()> {
        let db_path = "/tmp/mysql_vs_sqlite_turso_concurrency.db";
        if Path::new(db_path).exists() {
            fs::remove_file(db_path).await.with_context(|| format!("failed removing {db_path}"))?;
        }

        let db = Builder::new_local(db_path).build().await.context("failed to build test turso db")?;
        let conn = Arc::new(db.connect().context("failed to open test turso connection")?);
        conn.busy_timeout(Duration::from_secs(10)).context("failed to set test busy timeout")?;

        prepare_schema(&conn).await?;

        let writer_count = 12;
        let rows_per_writer = 40;
        let mut write_tasks = Vec::with_capacity(writer_count);
        for writer_id in 0..writer_count {
            let writer_conn = Arc::clone(&conn);
            write_tasks.push(tokio::spawn(async move {
                let start = writer_id * rows_per_writer;
                let end = start + rows_per_writer;
                for key in start..end {
                    let key_i64 = i64::try_from(key).context("key conversion failed")?;
                    writer_conn
                        .execute(
                            "INSERT INTO benchmark_items (stable_key, payload, counter) VALUES (?1, ?2, 1)",
                            params_from_iter(vec![Value::from(key_i64), Value::from(format!("payload-{key}"))]),
                        )
                        .await
                        .with_context(|| format!("failed insert at key {key}"))?;
                }
                Ok::<(), anyhow::Error>(())
            }));
        }

        for join_result in join_all(write_tasks).await {
            join_result.context("writer task join failed")??;
        }

        let total_rows = writer_count * rows_per_writer;
        let mut read_tasks = Vec::with_capacity(total_rows);
        for key in 0..total_rows {
            let reader_conn = Arc::clone(&conn);
            read_tasks.push(tokio::spawn(async move {
                let key_i64 = i64::try_from(key).context("read key conversion failed")?;
                let mut rows = reader_conn
                    .query("SELECT counter FROM benchmark_items WHERE stable_key = ?", [key_i64])
                    .await
                    .with_context(|| format!("failed read at key {key}"))?;
                let row =
                    rows.next().await.context("failed while iterating read row")?.context("missing row during read")?;
                let counter = row.get::<i64>(0).context("counter decode failed")?;
                Ok::<i64, anyhow::Error>(counter)
            }));
        }

        for join_result in join_all(read_tasks).await {
            let counter = join_result.context("reader task join failed")??;
            anyhow::ensure!(counter == 1, "expected counter=1, got {counter}");
        }

        Ok(())
    }
}
