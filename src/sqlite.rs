use std::cmp;
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use sqlx::pool::PoolConnection;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Pool, Sqlite};
use tokio::sync::{mpsc, oneshot};
use tokio::time;

use crate::db::{DbEngine, Param};

const SQLITE_INSERT_BATCH_MAX_ROWS: usize = 128;
const SQLITE_INSERT_BATCH_MAX_BYTES: usize = 256 * 1024;
const SQLITE_INSERT_BATCH_MAX_WAIT: Duration = Duration::from_millis(2);

// Application-level SQLite write coordinator.
//
// This replaces direct multi-connection write contention with one explicit queue.
// Producer tasks can stay highly concurrent, but SQLite write access is serialized
// by this coordinator in a predictable FIFO-like flow.
//
// The writer can batch multiple requests into one transaction, reducing:
// - lock handoffs,
// - per-transaction fsync overhead,
// - overall write amplification under contention.
#[derive(Clone)]
pub struct SqliteInsertCoordinator {
    tx: mpsc::Sender<SqliteInsertRequest>,
}

// Operations supported by the single writer.
// We include update so both benchmark write phases share the same queue path.
enum SqliteWriteOperation {
    Insert { stable_key: i64, payload: String },
    Update { stable_key: i64 },
}

struct SqliteInsertRequest {
    operation: SqliteWriteOperation,
    reply_tx: oneshot::Sender<Result<()>>,
}

pub async fn setup_sqlite(path: &str, concurrency: usize) -> Result<DbEngine> {
    let connect_options = SqliteConnectOptions::new()
        .filename(Path::new(path))
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Normal)
        .busy_timeout(Duration::from_secs(30));

    let max_connections = max_connections_for_sqlite(concurrency)?;
    let pool = SqlitePoolOptions::new()
        .max_connections(max_connections)
        .acquire_timeout(Duration::from_secs(30))
        .connect_with(connect_options)
        .await
        .with_context(|| format!("failed to connect sqlite at {path}"))?;

    sqlx::query("PRAGMA mmap_size = 268435456;")
        .execute(&pool)
        .await
        .context("failed to apply sqlite mmap_size pragma")?;
    sqlx::query("PRAGMA temp_store = MEMORY;")
        .execute(&pool)
        .await
        .context("failed to apply sqlite temp_store pragma")?;
    sqlx::query("PRAGMA cache_size = -200000;")
        .execute(&pool)
        .await
        .context("failed to apply sqlite cache_size pragma")?;

    Ok(DbEngine::Sqlite(pool))
}

fn max_connections_for_sqlite(concurrency: usize) -> Result<u32> {
    // sqlx expects u32; convert explicitly so extremely large CLI values
    // fail fast with context instead of silently truncating.
    u32::try_from(concurrency + 4).context("sqlite max_connections overflow")
}

pub async fn prepare_schema(pool: &Pool<Sqlite>) -> Result<()> {
    sqlx::query("DROP TABLE IF EXISTS benchmark_items").execute(pool).await.context("failed to drop sqlite table")?;

    sqlx::query(
        "CREATE TABLE benchmark_items (
            id INTEGER PRIMARY KEY,
            stable_key INTEGER NOT NULL UNIQUE,
            payload TEXT NOT NULL,
            counter INTEGER NOT NULL
         )",
    )
    .execute(pool)
    .await
    .context("failed to create sqlite table")?;

    Ok(())
}

pub async fn execute(pool: &Pool<Sqlite>, sql: &str, params: &[Param]) -> Result<()> {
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

pub async fn fetch_counter(pool: &Pool<Sqlite>, stable_key: i64) -> Result<i64> {
    let row = sqlx::query_scalar::<_, i64>("SELECT counter FROM benchmark_items WHERE stable_key = ?")
        .bind(stable_key)
        .fetch_one(pool)
        .await?;
    Ok(row)
}

impl SqliteInsertCoordinator {
    pub async fn new(pool: Pool<Sqlite>, queue_capacity: usize) -> Result<Self> {
        // Hold one long-lived connection for all queued writes.
        // This avoids connection checkout churn and keeps write behavior consistent.
        let connection = pool.acquire().await.context("failed to acquire sqlite write connection")?;

        // Bounded queue to cap memory usage and provide natural backpressure.
        // Capacity scales with benchmark operation count but never below one batch.
        let (tx, rx) = mpsc::channel(cmp::max(queue_capacity, SQLITE_INSERT_BATCH_MAX_ROWS));

        tokio::spawn(async move {
            run_sqlite_insert_writer(connection, rx).await;
        });

        Ok(Self { tx })
    }

    pub async fn insert(&self, stable_key: i64, payload: String) -> Result<()> {
        // Caller waits for a per-request acknowledgment.
        // This keeps measured latency end-to-end (enqueue + wait + commit).
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(SqliteInsertRequest { operation: SqliteWriteOperation::Insert { stable_key, payload }, reply_tx })
            .await
            .context("sqlite insert queue closed")?;

        reply_rx.await.context("sqlite insert response dropped")?
    }

    pub async fn update(&self, stable_key: i64) -> Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(SqliteInsertRequest { operation: SqliteWriteOperation::Update { stable_key }, reply_tx })
            .await
            .context("sqlite update queue closed")?;

        reply_rx.await.context("sqlite update response dropped")?
    }
}

async fn run_sqlite_insert_writer(mut connection: PoolConnection<Sqlite>, mut rx: mpsc::Receiver<SqliteInsertRequest>) {
    while let Some(first) = rx.recv().await {
        // Build a micro-batch and flush based on rows/bytes/time.
        // This balances throughput (bigger batches) and latency (short wait cap).
        let mut batch = Vec::with_capacity(SQLITE_INSERT_BATCH_MAX_ROWS);
        let mut batch_bytes = 0;
        let mut channel_closed = false;

        batch_bytes += operation_payload_size(&first.operation);
        batch.push(first);

        let deadline = Instant::now() + SQLITE_INSERT_BATCH_MAX_WAIT;
        while batch.len() < SQLITE_INSERT_BATCH_MAX_ROWS && batch_bytes < SQLITE_INSERT_BATCH_MAX_BYTES {
            match rx.try_recv() {
                Ok(request) => {
                    batch_bytes += operation_payload_size(&request.operation);
                    batch.push(request);
                }
                Err(mpsc::error::TryRecvError::Empty) => {
                    let now = Instant::now();
                    if now >= deadline {
                        break;
                    }

                    match time::timeout(deadline - now, rx.recv()).await {
                        Ok(Some(request)) => {
                            batch_bytes += operation_payload_size(&request.operation);
                            batch.push(request);
                        }
                        Ok(None) => {
                            channel_closed = true;
                            break;
                        }
                        Err(_) => break,
                    }
                }
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    channel_closed = true;
                    break;
                }
            }
        }

        execute_sqlite_insert_batch(&mut connection, batch).await;
        if channel_closed {
            break;
        }
    }
}

async fn execute_sqlite_insert_batch(connection: &mut PoolConnection<Sqlite>, batch: Vec<SqliteInsertRequest>) {
    let insert_result = async {
        // Grab write intent immediately for a more predictable writer schedule.
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut **connection)
            .await
            .context("failed to begin sqlite insert batch")?;

        for request in &batch {
            match &request.operation {
                SqliteWriteOperation::Insert { stable_key, payload } => {
                    sqlx::query("INSERT INTO benchmark_items (stable_key, payload, counter) VALUES (?, ?, 0)")
                        .bind(*stable_key)
                        .bind(payload)
                        .execute(&mut **connection)
                        .await
                        .with_context(|| format!("failed to insert stable_key {stable_key}"))?;
                }
                SqliteWriteOperation::Update { stable_key } => {
                    sqlx::query("UPDATE benchmark_items SET counter = counter + 1 WHERE stable_key = ?")
                        .bind(*stable_key)
                        .execute(&mut **connection)
                        .await
                        .with_context(|| format!("failed to update stable_key {stable_key}"))?;
                }
            }
        }

        sqlx::query("COMMIT").execute(&mut **connection).await.context("failed to commit sqlite insert batch")?;

        Ok::<(), anyhow::Error>(())
    }
    .await;

    if let Err(error) = &insert_result {
        // If any operation fails, roll back the full batch.
        // We still reply to each caller with an error so no task hangs.
        let _ = sqlx::query("ROLLBACK").execute(&mut **connection).await;
        let error_message = format!("sqlite write batch failed: {error:#}");
        for request in batch {
            let _ = request.reply_tx.send(Err(anyhow!(error_message.clone())));
        }
        return;
    }

    for request in batch {
        let _ = request.reply_tx.send(Ok(()));
    }
}

fn operation_payload_size(operation: &SqliteWriteOperation) -> usize {
    match operation {
        SqliteWriteOperation::Insert { payload, .. } => payload.len(),
        // Updates are tiny; use a small constant only for byte-threshold accounting.
        SqliteWriteOperation::Update { .. } => 8,
    }
}
