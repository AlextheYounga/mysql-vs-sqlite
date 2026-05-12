use std::cmp;
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use sqlx::pool::PoolConnection;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Pool, Sqlite};
use tokio::sync::{mpsc, oneshot};
use tokio::time;

use crate::{DbEngine, Param};

const SQLITE_INSERT_BATCH_MAX_ROWS: usize = 128;
const SQLITE_INSERT_BATCH_MAX_BYTES: usize = 256 * 1024;
const SQLITE_INSERT_BATCH_MAX_WAIT: Duration = Duration::from_millis(2);

#[derive(Clone)]
pub struct SqliteInsertCoordinator {
    tx: mpsc::Sender<SqliteInsertRequest>,
}

struct SqliteInsertRequest {
    stable_key: i64,
    payload: String,
    reply_tx: oneshot::Sender<Result<()>>,
}

pub async fn setup_sqlite(path: &str, concurrency: usize) -> Result<DbEngine> {
    let connect_options = SqliteConnectOptions::new()
        .filename(Path::new(path))
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Normal)
        .busy_timeout(Duration::from_secs(30));

    let pool = SqlitePoolOptions::new()
        .max_connections((concurrency + 4) as u32)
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

pub async fn execute(pool: &Pool<Sqlite>, sql: &str, params: &[Param]) -> Result<()> {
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

pub async fn fetch_counter(pool: &Pool<Sqlite>, stable_key: i64) -> Result<i64> {
    let row = sqlx::query_scalar::<_, i64>("SELECT counter FROM benchmark_items WHERE stable_key = ?")
        .bind(stable_key)
        .fetch_one(pool)
        .await?;
    Ok(row)
}

impl SqliteInsertCoordinator {
    pub async fn new(pool: Pool<Sqlite>, queue_capacity: usize) -> Result<Self> {
        let connection = pool.acquire().await.context("failed to acquire sqlite write connection")?;
        let (tx, rx) = mpsc::channel(cmp::max(queue_capacity, SQLITE_INSERT_BATCH_MAX_ROWS));

        tokio::spawn(async move {
            run_sqlite_insert_writer(connection, rx).await;
        });

        Ok(Self { tx })
    }

    pub async fn insert(&self, stable_key: i64, payload: String) -> Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(SqliteInsertRequest { stable_key, payload, reply_tx })
            .await
            .context("sqlite insert queue closed")?;

        reply_rx.await.context("sqlite insert response dropped")?
    }
}

async fn run_sqlite_insert_writer(mut connection: PoolConnection<Sqlite>, mut rx: mpsc::Receiver<SqliteInsertRequest>) {
    while let Some(first) = rx.recv().await {
        let mut batch = Vec::with_capacity(SQLITE_INSERT_BATCH_MAX_ROWS);
        let mut batch_bytes = 0;
        let mut channel_closed = false;

        batch_bytes += first.payload.len();
        batch.push(first);

        let deadline = Instant::now() + SQLITE_INSERT_BATCH_MAX_WAIT;
        while batch.len() < SQLITE_INSERT_BATCH_MAX_ROWS && batch_bytes < SQLITE_INSERT_BATCH_MAX_BYTES {
            match rx.try_recv() {
                Ok(request) => {
                    batch_bytes += request.payload.len();
                    batch.push(request);
                }
                Err(mpsc::error::TryRecvError::Empty) => {
                    let now = Instant::now();
                    if now >= deadline {
                        break;
                    }

                    match time::timeout(deadline - now, rx.recv()).await {
                        Ok(Some(request)) => {
                            batch_bytes += request.payload.len();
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
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut **connection)
            .await
            .context("failed to begin sqlite insert batch")?;

        for request in &batch {
            sqlx::query("INSERT INTO benchmark_items (stable_key, payload, counter) VALUES (?, ?, 0)")
                .bind(request.stable_key)
                .bind(&request.payload)
                .execute(&mut **connection)
                .await
                .with_context(|| format!("failed to insert stable_key {}", request.stable_key))?;
        }

        sqlx::query("COMMIT").execute(&mut **connection).await.context("failed to commit sqlite insert batch")?;

        Ok::<(), anyhow::Error>(())
    }
    .await;

    if let Err(error) = &insert_result {
        let _ = sqlx::query("ROLLBACK").execute(&mut **connection).await;
        let error_message = format!("sqlite insert batch failed: {error:#}");
        for request in batch {
            let _ = request.reply_tx.send(Err(anyhow!(error_message.clone())));
        }
        return;
    }

    for request in batch {
        let _ = request.reply_tx.send(Ok(()));
    }
}
