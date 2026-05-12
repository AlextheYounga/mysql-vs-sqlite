use std::cmp;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use clap::Parser;
use futures::future::join_all;
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
use sqlx::pool::PoolConnection;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{MySql, Pool, Sqlite};
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::time;

const SQLITE_INSERT_BATCH_MAX_ROWS: usize = 128;
const SQLITE_INSERT_BATCH_MAX_BYTES: usize = 256 * 1024;
const SQLITE_INSERT_BATCH_MAX_WAIT: Duration = Duration::from_millis(2);

#[derive(Parser, Debug)]
#[command(author, version, about)]
struct Args {
    #[arg(long, default_value = "mysql://root:root@127.0.0.1:3306/bench")]
    mysql_url: String,
    #[arg(long, default_value = "./bench.sqlite")]
    sqlite_path: String,
    #[arg(long, default_value_t = 200_000)]
    seed_rows: usize,
    #[arg(long, default_value_t = 300_000)]
    operations: usize,
    #[arg(long)]
    concurrency: Option<usize>,
    #[arg(long, default_value_t = 1024)]
    payload_bytes: usize,
}

#[derive(Clone)]
enum DbEngine {
    MySql(Pool<MySql>),
    Sqlite(Pool<Sqlite>),
}

struct BenchResult {
    db: &'static str,
    phase: &'static str,
    total_ops: usize,
    wall_time: Duration,
    ops_per_sec: f64,
    p50_ms: f64,
    p95_ms: f64,
}

#[derive(Clone)]
struct SqliteInsertCoordinator {
    tx: mpsc::Sender<SqliteInsertRequest>,
}

struct SqliteInsertRequest {
    stable_key: i64,
    payload: String,
    reply_tx: oneshot::Sender<Result<()>>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let concurrency = args.concurrency.unwrap_or_else(|| cmp::max(num_cpus::get() * 4, 16));

    println!("== Benchmark Parameters ==");
    println!("seed_rows: {}", args.seed_rows);
    println!("operations: {}", args.operations);
    println!("concurrency: {}", concurrency);
    println!("payload_bytes: {}", args.payload_bytes);
    println!();

    let sqlite = setup_sqlite(&args.sqlite_path, concurrency).await?;
    let mysql = setup_mysql(&args.mysql_url, concurrency).await?;

    prepare_schema(&sqlite).await?;
    prepare_schema(&mysql).await?;

    seed_data(&sqlite, args.seed_rows, args.payload_bytes, concurrency).await?;
    seed_data(&mysql, args.seed_rows, args.payload_bytes, concurrency).await?;

    let sqlite_results =
        run_suite("sqlite", &sqlite, args.seed_rows, args.operations, args.payload_bytes, concurrency).await?;

    let mysql_results =
        run_suite("mysql", &mysql, args.seed_rows, args.operations, args.payload_bytes, concurrency).await?;

    println!("\n== Results ==");
    print_results(&sqlite_results);
    print_results(&mysql_results);

    Ok(())
}

fn print_results(results: &[BenchResult]) {
    for item in results {
        println!(
            "{:>7} | {:<11} ops={} time={:.2}s throughput={:.2} ops/s p50={:.3}ms p95={:.3}ms",
            item.db,
            item.phase,
            item.total_ops,
            item.wall_time.as_secs_f64(),
            item.ops_per_sec,
            item.p50_ms,
            item.p95_ms
        );
    }
}

async fn setup_sqlite(path: &str, concurrency: usize) -> Result<DbEngine> {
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

async fn setup_mysql(url: &str, concurrency: usize) -> Result<DbEngine> {
    let connect_options: MySqlConnectOptions = url.parse().with_context(|| format!("invalid mysql url: {url}"))?;

    let pool = MySqlPoolOptions::new()
        .max_connections((concurrency + 16) as u32)
        .acquire_timeout(Duration::from_secs(30))
        .connect_with(connect_options)
        .await
        .with_context(|| format!("failed to connect mysql at {url}"))?;

    Ok(DbEngine::MySql(pool))
}

async fn prepare_schema(engine: &DbEngine) -> Result<()> {
    execute(engine, "DROP TABLE IF EXISTS benchmark_items", "DROP TABLE IF EXISTS benchmark_items", &[]).await?;

    execute(
        engine,
        "CREATE TABLE benchmark_items (
            id BIGINT PRIMARY KEY AUTO_INCREMENT,
            stable_key BIGINT NOT NULL UNIQUE,
            payload TEXT NOT NULL,
            counter BIGINT NOT NULL
         ) ENGINE=InnoDB",
        "CREATE TABLE benchmark_items (
            id INTEGER PRIMARY KEY,
            stable_key INTEGER NOT NULL UNIQUE,
            payload TEXT NOT NULL,
            counter INTEGER NOT NULL
         )",
        &[],
    )
    .await
}

async fn seed_data(engine: &DbEngine, seed_rows: usize, payload_bytes: usize, concurrency: usize) -> Result<()> {
    let payload = "x".repeat(payload_bytes);
    let chunk = cmp::max(seed_rows / concurrency, 1);
    let jobs = cmp::max(seed_rows.div_ceil(chunk), 1);

    let mut tasks = Vec::with_capacity(jobs);
    for task_id in 0..jobs {
        let db = engine.clone();
        let payload_clone = payload.clone();
        let start = task_id * chunk;
        let end = cmp::min(start + chunk, seed_rows);
        if start >= end {
            continue;
        }
        tasks.push(tokio::spawn(async move {
            for stable_key in start..end {
                let key_i64 = i64::try_from(stable_key).with_context(|| format!("seed key overflow: {stable_key}"))?;
                execute(
                    &db,
                    "INSERT INTO benchmark_items (stable_key, payload, counter) VALUES (?, ?, 0)",
                    "INSERT INTO benchmark_items (stable_key, payload, counter) VALUES (?, ?, 0)",
                    &[Param::I64(key_i64), Param::Str(payload_clone.clone())],
                )
                .await?;
            }
            Ok::<(), anyhow::Error>(())
        }));
    }

    for task in tasks {
        task.await.context("seed task join failed")??;
    }

    Ok(())
}

async fn run_suite(
    db_name: &'static str,
    engine: &DbEngine,
    seed_rows: usize,
    operations: usize,
    payload_bytes: usize,
    concurrency: usize,
) -> Result<Vec<BenchResult>> {
    let mut out = Vec::new();
    let sqlite_insert_coordinator = match engine {
        DbEngine::Sqlite(pool) => Some(SqliteInsertCoordinator::new(pool.clone(), operations).await?),
        DbEngine::MySql(_) => None,
    };

    out.push(
        run_phase(db_name, "insert", operations, concurrency, {
            let db = engine.clone();
            let payload = "i".repeat(payload_bytes);
            let sqlite_insert_coordinator = sqlite_insert_coordinator.clone();
            move |idx| {
                let db = db.clone();
                let payload = payload.clone();
                let sqlite_insert_coordinator = sqlite_insert_coordinator.clone();
                async move {
                    let stable_key = seed_rows + idx;
                    let key_i64 =
                        i64::try_from(stable_key).with_context(|| format!("insert key overflow: {stable_key}"))?;
                    match (&db, sqlite_insert_coordinator) {
                        (DbEngine::Sqlite(_), Some(coordinator)) => coordinator.insert(key_i64, payload).await,
                        _ => {
                            execute(
                                &db,
                                "INSERT INTO benchmark_items (stable_key, payload, counter) VALUES (?, ?, 0)",
                                "INSERT INTO benchmark_items (stable_key, payload, counter) VALUES (?, ?, 0)",
                                &[Param::I64(key_i64), Param::Str(payload)],
                            )
                            .await
                        }
                    }
                }
            }
        })
        .await?,
    );

    out.push(
        run_phase(db_name, "point-read", operations, concurrency, {
            let db = engine.clone();
            move |idx| {
                let db = db.clone();
                async move {
                    let modulus = cmp::max(seed_rows + operations, 1);
                    let stable_key = idx % modulus;
                    let key_i64 =
                        i64::try_from(stable_key).with_context(|| format!("read key overflow: {stable_key}"))?;
                    fetch_counter(&db, key_i64).await?;
                    Ok(())
                }
            }
        })
        .await?,
    );

    out.push(
        run_phase(db_name, "update", operations, concurrency, {
            let db = engine.clone();
            move |idx| {
                let db = db.clone();
                async move {
                    let modulus = cmp::max(seed_rows + operations, 1);
                    let stable_key = idx % modulus;
                    let key_i64 =
                        i64::try_from(stable_key).with_context(|| format!("update key overflow: {stable_key}"))?;
                    execute(
                        &db,
                        "UPDATE benchmark_items SET counter = counter + 1 WHERE stable_key = ?",
                        "UPDATE benchmark_items SET counter = counter + 1 WHERE stable_key = ?",
                        &[Param::I64(key_i64)],
                    )
                    .await
                }
            }
        })
        .await?,
    );

    Ok(out)
}

async fn run_phase<F, Fut>(
    db_name: &'static str,
    phase: &'static str,
    operations: usize,
    concurrency: usize,
    operation_fn: F,
) -> Result<BenchResult>
where
    F: Fn(usize) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<()>> + Send + 'static,
{
    let op = Arc::new(operation_fn);
    let latencies_us = Arc::new(Mutex::new(Vec::<u64>::with_capacity(operations)));

    let start = Instant::now();
    let mut tasks = Vec::with_capacity(concurrency);
    let per_worker = operations.div_ceil(concurrency);

    for worker_id in 0..concurrency {
        let operation = Arc::clone(&op);
        let latencies = Arc::clone(&latencies_us);
        let worker_start = worker_id * per_worker;
        let worker_end = cmp::min(worker_start + per_worker, operations);
        if worker_start >= worker_end {
            continue;
        }

        tasks.push(tokio::spawn(async move {
            let mut local_lat = Vec::with_capacity(worker_end - worker_start);
            for idx in worker_start..worker_end {
                let op_start = Instant::now();
                operation(idx).await?;
                let micros = op_start.elapsed().as_micros();
                let micros_u64 = u64::try_from(micros).context("latency conversion overflow")?;
                local_lat.push(micros_u64);
            }
            let mut guard = latencies.lock().await;
            guard.extend(local_lat);
            Ok::<(), anyhow::Error>(())
        }));
    }

    let completed = join_all(tasks).await;
    for result in completed {
        result.context("benchmark worker join failed")??;
    }

    let elapsed = start.elapsed();
    let mut latencies = latencies_us.lock().await;
    latencies.sort_unstable();

    let p50 = percentile_ms(&latencies, 50.0);
    let p95 = percentile_ms(&latencies, 95.0);

    let seconds = elapsed.as_secs_f64();
    let throughput = if seconds > 0.0 { operations as f64 / seconds } else { 0.0 };

    Ok(BenchResult {
        db: db_name,
        phase,
        total_ops: operations,
        wall_time: elapsed,
        ops_per_sec: throughput,
        p50_ms: p50,
        p95_ms: p95,
    })
}

fn percentile_ms(sorted_latencies_us: &[u64], p: f64) -> f64 {
    if sorted_latencies_us.is_empty() {
        return 0.0;
    }
    let last = sorted_latencies_us.len() - 1;
    let rank = ((p / 100.0) * last as f64).round() as usize;
    sorted_latencies_us[cmp::min(rank, last)] as f64 / 1000.0
}

impl SqliteInsertCoordinator {
    async fn new(pool: Pool<Sqlite>, queue_capacity: usize) -> Result<Self> {
        let connection = pool.acquire().await.context("failed to acquire sqlite write connection")?;
        let (tx, rx) = mpsc::channel(cmp::max(queue_capacity, SQLITE_INSERT_BATCH_MAX_ROWS));

        tokio::spawn(async move {
            run_sqlite_insert_writer(connection, rx).await;
        });

        Ok(Self { tx })
    }

    async fn insert(&self, stable_key: i64, payload: String) -> Result<()> {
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

async fn fetch_counter(engine: &DbEngine, stable_key: i64) -> Result<i64> {
    match engine {
        DbEngine::MySql(pool) => {
            let row = sqlx::query_scalar::<_, i64>("SELECT counter FROM benchmark_items WHERE stable_key = ?")
                .bind(stable_key)
                .fetch_one(pool)
                .await?;
            Ok(row)
        }
        DbEngine::Sqlite(pool) => {
            let row = sqlx::query_scalar::<_, i64>("SELECT counter FROM benchmark_items WHERE stable_key = ?")
                .bind(stable_key)
                .fetch_one(pool)
                .await?;
            Ok(row)
        }
    }
}

#[derive(Clone)]
enum Param {
    I64(i64),
    Str(String),
}

async fn execute(engine: &DbEngine, mysql_sql: &str, sqlite_sql: &str, params: &[Param]) -> Result<()> {
    match engine {
        DbEngine::MySql(pool) => {
            let mut q = sqlx::query(mysql_sql);
            for param in params {
                q = match param {
                    Param::I64(v) => q.bind(*v),
                    Param::Str(v) => q.bind(v),
                };
            }
            q.execute(pool).await?;
            Ok(())
        }
        DbEngine::Sqlite(pool) => {
            let mut q = sqlx::query(sqlite_sql);
            for param in params {
                q = match param {
                    Param::I64(v) => q.bind(*v),
                    Param::Str(v) => q.bind(v),
                };
            }
            q.execute(pool).await?;
            Ok(())
        }
    }
}
