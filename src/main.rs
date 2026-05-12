use std::cmp;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result};
use clap::Parser;
use futures::future::join_all;
use tokio::sync::Mutex;

mod db;
mod mysql;
mod sqlite;

use db::{BenchConfig, BenchResult, DbEngine, Param};
use sqlite::SqliteInsertCoordinator;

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

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let config = build_bench_config(&args);

    println!("== Benchmark Parameters ==");
    println!("seed_rows: {}", config.seed_rows);
    println!("operations: {}", config.operations);
    println!("concurrency: {}", config.concurrency);
    println!("payload_bytes: {}", config.payload_bytes);
    println!();

    let databases = db::setup_databases(&args.sqlite_path, &args.mysql_url, config.concurrency).await?;
    let sqlite = databases.sqlite;
    let mysql = databases.mysql;

    sqlite.prepare_schema().await?;
    mysql.prepare_schema().await?;

    seed_data(&sqlite, config).await?;
    seed_data(&mysql, config).await?;

    let sqlite_results = run_suite("sqlite", &sqlite, config).await?;

    let mysql_results = run_suite("mysql", &mysql, config).await?;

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

fn build_bench_config(args: &Args) -> BenchConfig {
    let concurrency = args.concurrency.unwrap_or_else(|| cmp::max(num_cpus::get() * 4, 16));
    BenchConfig {
        seed_rows: args.seed_rows,
        operations: args.operations,
        payload_bytes: args.payload_bytes,
        concurrency,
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
    let mut out = Vec::new();
    let sqlite_insert_coordinator = match engine {
        DbEngine::Sqlite(pool) => Some(SqliteInsertCoordinator::new(pool.clone(), config.operations).await?),
        DbEngine::MySql(_) => None,
    };

    out.push(
        run_phase(
            PhaseConfig {
                db_name,
                phase_name: "insert",
                operation_count: config.operations,
                worker_count: config.concurrency,
            },
            {
                let db = engine.clone();
                let payload = "i".repeat(config.payload_bytes);
                let sqlite_insert_coordinator = sqlite_insert_coordinator.clone();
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
            },
        )
        .await?,
    );

    out.push(
        run_phase(
            PhaseConfig {
                db_name,
                phase_name: "point-read",
                operation_count: config.operations,
                worker_count: config.concurrency,
            },
            {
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
            },
        )
        .await?,
    );

    out.push(
        run_phase(
            PhaseConfig {
                db_name,
                phase_name: "update",
                operation_count: config.operations,
                worker_count: config.concurrency,
            },
            {
                let db = engine.clone();
                let sqlite_insert_coordinator = sqlite_insert_coordinator.clone();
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
                        db.execute_uniform(
                            "UPDATE benchmark_items SET counter = counter + 1 WHERE stable_key = ?",
                            &params,
                        )
                        .await
                    }
                }
            },
        )
        .await?,
    );

    Ok(out)
}

struct PhaseConfig {
    db_name: &'static str,
    phase_name: &'static str,
    operation_count: usize,
    worker_count: usize,
}

async fn run_phase<F, Fut>(config: PhaseConfig, operation_fn: F) -> Result<BenchResult>
where
    F: Fn(usize) -> Fut + Send + Sync + 'static,
    Fut: core::future::Future<Output = Result<()>> + Send + 'static,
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

    let p50 = percentile_ms(&latencies, 50.0);
    let p95 = percentile_ms(&latencies, 95.0);

    let seconds = elapsed.as_secs_f64();
    let throughput = if seconds > 0.0 { config.operation_count as f64 / seconds } else { 0.0 };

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

fn percentile_ms(sorted_latencies_us: &[u64], p: f64) -> f64 {
    if sorted_latencies_us.is_empty() {
        return 0.0;
    }
    let last = sorted_latencies_us.len() - 1;
    let rank = ((p / 100.0) * last as f64).round() as usize;
    sorted_latencies_us[cmp::min(rank, last)] as f64 / 1000.0
}

fn to_i64_key(key: usize, phase: &str) -> Result<i64> {
    i64::try_from(key).with_context(|| format!("{phase} key overflow: {key}"))
}
