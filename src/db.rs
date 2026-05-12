use std::time::Duration;

use anyhow::Result;
use sqlx::{MySql, Pool, Sqlite};

use crate::{mysql, sqlite};

#[derive(Clone)]
pub enum DbEngine {
    MySql(Pool<MySql>),
    Sqlite(Pool<Sqlite>),
}

#[derive(Clone)]
pub enum Param {
    I64(i64),
    Str(String),
}

#[derive(Copy, Clone)]
pub struct BenchConfig {
    pub seed_rows: usize,
    pub operations: usize,
    pub payload_bytes: usize,
    pub concurrency: usize,
}

pub struct BenchResult {
    pub db: &'static str,
    pub phase: &'static str,
    pub total_ops: usize,
    pub wall_time: Duration,
    pub ops_per_sec: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
}

pub struct Databases {
    pub sqlite: DbEngine,
    pub mysql: DbEngine,
}

pub async fn setup_databases(sqlite_path: &str, mysql_url: &str, concurrency: usize) -> Result<Databases> {
    let sqlite = sqlite::setup_sqlite(sqlite_path, concurrency).await?;
    let mysql = mysql::setup_mysql(mysql_url, concurrency).await?;
    Ok(Databases { sqlite, mysql })
}

impl DbEngine {
    pub async fn prepare_schema(&self) -> Result<()> {
        match self {
            DbEngine::MySql(pool) => mysql::prepare_schema(pool).await,
            DbEngine::Sqlite(pool) => sqlite::prepare_schema(pool).await,
        }
    }

    pub async fn execute_uniform(&self, sql: &str, params: &[Param]) -> Result<()> {
        match self {
            DbEngine::MySql(pool) => mysql::execute(pool, sql, params).await,
            DbEngine::Sqlite(pool) => sqlite::execute(pool, sql, params).await,
        }
    }

    pub async fn fetch_counter(&self, stable_key: i64) -> Result<i64> {
        match self {
            DbEngine::MySql(pool) => mysql::fetch_counter(pool, stable_key).await,
            DbEngine::Sqlite(pool) => sqlite::fetch_counter(pool, stable_key).await,
        }
    }
}
