use std::cmp;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result};
use clap::Parser;
use futures::future::join_all;
use std::future::Future;
use tokio::sync::Mutex;

mod db;
mod mysql;
mod sqlite;
mod turso;

use db::{BenchConfig, BenchResult, DbEngine, Param, TursoJournalMode};
use sqlite::SqliteInsertCoordinator;

#[derive(Parser, Debug)]
#[command(author, version, about)]
struct Args {
    #[arg(long, default_value = "mysql://root:root@127.0.0.1:3306/bench")]
    mysql_url: String,
    #[arg(long, default_value = "./bench.sqlite")]
    sqlite_path: String,
    #[arg(long, default_value = "./bench.turso")]
    turso_path: String,
    #[arg(long, default_value = "wal")]
    turso_journal_mode: String,
    #[arg(long, default_value_t = 200_000)]
    seed_rows: usize,
    #[arg(long, default_value_t = 300_000)]
    operations: usize,
    #[arg(long)]
    concurrency: Option<usize>,
    #[arg(long, default_value_t = 1024)]
    payload_bytes: usize,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let config = build_bench_config(&args);
    let turso_journal_mode = parse_turso_journal_mode(&args.turso_journal_mode)?;

    reset_local_db_files(&args.sqlite_path, &args.turso_path).await?;

    println!("== Benchmark Parameters ==");
    println!("seed_rows: {}", config.seed_rows);
    println!("operations: {}", config.operations);
    println!("concurrency: {}", config.concurrency);
    println!("payload_bytes: {}", config.payload_bytes);
    println!("turso_journal_mode: {}", turso_journal_mode.as_str());
    println!();

    let databases = db::setup_databases(
        &args.sqlite_path,
        &args.mysql_url,
        &args.turso_path,
        turso_journal_mode,
        config.concurrency,
    )
    .await?;
    let sqlite = databases.sqlite;
    let mysql = databases.mysql;
    let turso = databases.turso;

    sqlite.prepare_schema().await?;
    mysql.prepare_schema().await?;
    turso.prepare_schema().await?;

    seed_data(&sqlite, config).await?;
    seed_data(&mysql, config).await?;
    seed_data(&turso, config).await?;

    let sqlite_results = run_suite("sqlite", &sqlite, config).await?;

    let mysql_results = run_suite("mysql", &mysql, config).await?;
    let turso_results = run_suite("turso", &turso, config).await?;

    println!("\n== Results ==");
    print_results(&sqlite_results);
    print_results(&mysql_results);
    print_results(&turso_results);

    Ok(())
}

async fn reset_local_db_files(sqlite_path: &str, turso_path: &str) -> Result<()> {
    remove_if_exists(sqlite_path).await?;
    remove_if_exists(turso_path).await?;
    Ok(())
}

async fn remove_if_exists(path: &str) -> Result<()> {
    if !Path::new(path).exists() {
        return Ok(());
    }

    tokio::fs::remove_file(path).await.with_context(|| format!("failed to remove database file at {path}"))?;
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

fn build_bench_config(args: &Args) -> BenchConfig {
    let concurrency = args.concurrency.unwrap_or_else(|| cmp::max(num_cpus::get() * 4, 16));
    BenchConfig {
        seed_rows: args.seed_rows,
        operations: args.operations,
        payload_bytes: args.payload_bytes,
        concurrency,
    }
}

fn parse_turso_journal_mode(value: &str) -> Result<TursoJournalMode> {
    match value.to_ascii_lowercase().as_str() {
        "wal" => Ok(TursoJournalMode::Wal),
        "mvcc" => Ok(TursoJournalMode::Mvcc),
        other => anyhow::bail!("unsupported turso journal mode '{other}', expected 'wal' or 'mvcc'"),
    }
}

async fn seed_data(engine: &DbEngine, config: BenchConfig) -> Result<()> {
    let payload = "x".repeat(config.payload_bytes);
    let rows_per_job = cmp::max(config.seed_rows / config.concurrency, 1);
    let total_jobs = cmp::max(config.seed_rows.div_ceil(rows_per_job), 1);

    let mut tasks = Vec::with_capacity(total_jobs);
    for job_id in 0..total_jobs {
        let db = engine.clone();
        let payload_value = payload.clone();
        let start_key = job_id * rows_per_job;
        let end_key = cmp::min(start_key + rows_per_job, config.seed_rows);
        if start_key >= end_key {
            continue;
        }

        tasks.push(tokio::spawn(async move {
            for stable_key in start_key..end_key {
                let key_i64 = to_i64_key(stable_key, "seed")?;
                let params = [Param::I64(key_i64), Param::Str(payload_value.clone())];
                db.execute_uniform(
                    "INSERT INTO benchmark_items (stable_key, payload, counter) VALUES (?, ?, 0)",
                    &params,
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

async fn run_suite(db_name: &'static str, engine: &DbEngine, config: BenchConfig) -> Result<Vec<BenchResult>> {
    let mut results = Vec::new();
    let sqlite_insert_coordinator = match engine {
        DbEngine::Sqlite(pool) => Some(SqliteInsertCoordinator::new(pool.clone(), config.operations).await?),
        DbEngine::MySql(_) | DbEngine::Turso(_) => None,
    };

    results.push(run_insert_phase(db_name, engine, config, sqlite_insert_coordinator.clone()).await?);
    results.push(run_point_read_phase(db_name, engine, config).await?);
    results.push(run_update_phase(db_name, engine, config, sqlite_insert_coordinator).await?);
    Ok(results)
}

async fn run_insert_phase(
    db_name: &'static str,
    engine: &DbEngine,
    config: BenchConfig,
    sqlite_insert_coordinator: Option<SqliteInsertCoordinator>,
) -> Result<BenchResult> {
    run_phase(PhaseConfig::new(db_name, "insert", config), {
        let db = engine.clone();
        let payload = "i".repeat(config.payload_bytes);
        move |idx| {
            let db = db.clone();
            let payload = payload.clone();
            let sqlite_insert_coordinator = sqlite_insert_coordinator.clone();
            async move {
                let stable_key = config.seed_rows + idx;
                let key_i64 = to_i64_key(stable_key, "insert")?;
                if let (DbEngine::Sqlite(_), Some(coordinator)) = (&db, sqlite_insert_coordinator) {
                    return coordinator.insert(key_i64, payload).await;
                }

                let params = [Param::I64(key_i64), Param::Str(payload)];
                db.execute_uniform(
                    "INSERT INTO benchmark_items (stable_key, payload, counter) VALUES (?, ?, 0)",
                    &params,
                )
                .await
            }
        }
    })
    .await
}

async fn run_point_read_phase(db_name: &'static str, engine: &DbEngine, config: BenchConfig) -> Result<BenchResult> {
    run_phase(PhaseConfig::new(db_name, "point-read", config), {
        let db = engine.clone();
        move |idx| {
            let db = db.clone();
            async move {
                let modulus = cmp::max(config.seed_rows + config.operations, 1);
                let stable_key = idx % modulus;
                let key_i64 = to_i64_key(stable_key, "read")?;
                db.fetch_counter(key_i64).await?;
                Ok(())
            }
        }
    })
    .await
}

async fn run_update_phase(
    db_name: &'static str,
    engine: &DbEngine,
    config: BenchConfig,
    sqlite_insert_coordinator: Option<SqliteInsertCoordinator>,
) -> Result<BenchResult> {
    run_phase(PhaseConfig::new(db_name, "update", config), {
        let db = engine.clone();
        move |idx| {
            let db = db.clone();
            let sqlite_insert_coordinator = sqlite_insert_coordinator.clone();
            async move {
                let modulus = cmp::max(config.seed_rows + config.operations, 1);
                let stable_key = idx % modulus;
                let key_i64 = to_i64_key(stable_key, "update")?;
                if let (DbEngine::Sqlite(_), Some(coordinator)) = (&db, sqlite_insert_coordinator) {
                    return coordinator.update(key_i64).await;
                }

                let params = [Param::I64(key_i64)];
                db.execute_uniform("UPDATE benchmark_items SET counter = counter + 1 WHERE stable_key = ?", &params)
                    .await
            }
        }
    })
    .await
}

struct PhaseConfig {
    db_name: &'static str,
    phase_name: &'static str,
    operation_count: usize,
    worker_count: usize,
}

impl PhaseConfig {
    fn new(db_name: &'static str, phase_name: &'static str, config: BenchConfig) -> Self {
        Self { db_name, phase_name, operation_count: config.operations, worker_count: config.concurrency }
    }
}

async fn run_phase<F, Fut>(config: PhaseConfig, operation_fn: F) -> Result<BenchResult>
where
    F: Fn(usize) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    let op = Arc::new(operation_fn);
    let latencies_us = Arc::new(Mutex::new(Vec::<u64>::with_capacity(config.operation_count)));

    let start = Instant::now();
    let mut tasks = Vec::with_capacity(config.worker_count);
    let operations_per_worker = config.operation_count.div_ceil(config.worker_count);

    for worker_id in 0..config.worker_count {
        let operation = Arc::clone(&op);
        let latencies = Arc::clone(&latencies_us);
        let worker_start = worker_id * operations_per_worker;
        let worker_end = cmp::min(worker_start + operations_per_worker, config.operation_count);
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

    let p50 = percentile_ms(&latencies, 50);
    let p95 = percentile_ms(&latencies, 95);

    let seconds = elapsed.as_secs_f64();
    let throughput = if seconds > 0.0 { usize_to_f64(config.operation_count) / seconds } else { 0.0 };

    Ok(BenchResult {
        db: config.db_name,
        phase: config.phase_name,
        total_ops: config.operation_count,
        wall_time: elapsed,
        ops_per_sec: throughput,
        p50_ms: p50,
        p95_ms: p95,
    })
}

fn percentile_ms(sorted_latencies_us: &[u64], percentile: u8) -> f64 {
    if sorted_latencies_us.is_empty() {
        return 0.0;
    }

    let last = sorted_latencies_us.len() - 1;
    // Integer rank formula with +50 for nearest-integer rounding.
    // Avoids float->int casts and keeps clippy's checked-conversion rules happy.
    let rank = (last * usize::from(percentile) + 50) / 100;
    u64_to_f64(sorted_latencies_us[cmp::min(rank, last)]) / 1000.0
}

fn to_i64_key(key: usize, phase: &str) -> Result<i64> {
    i64::try_from(key).with_context(|| format!("{phase} key overflow: {key}"))
}

fn usize_to_f64(value: usize) -> f64 {
    // Throughput math only needs a practical finite value; clamp if input exceeds
    // exactly representable conversion path we allow under strict clippy settings.
    match u32::try_from(value) {
        Ok(v) => f64::from(v),
        Err(_) => f64::from(u32::MAX),
    }
}

fn u64_to_f64(value: u64) -> f64 {
    // Latency reporting is best-effort display data; clamp instead of failing the run
    // on impossible-to-display magnitudes.
    match u32::try_from(value) {
        Ok(v) => f64::from(v),
        Err(_) => f64::from(u32::MAX),
    }
}
