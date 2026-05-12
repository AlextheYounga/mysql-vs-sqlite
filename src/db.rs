use std::time::Duration;

use ::turso::Connection;
use anyhow::Result;
use sqlx::{MySql, Pool, Sqlite};

use crate::{mysql, sqlite, turso};

#[derive(Clone)]
pub enum DbEngine {
    MySql(Pool<MySql>),
    Sqlite(Pool<Sqlite>),
    Turso(Connection),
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
    pub turso: DbEngine,
}

pub async fn setup_databases(
    sqlite_path: &str,
    mysql_url: &str,
    turso_path: &str,
    concurrency: usize,
) -> Result<Databases> {
    let sqlite = sqlite::setup_sqlite(sqlite_path, concurrency).await?;
    let mysql = mysql::setup_mysql(mysql_url, concurrency).await?;
    let turso = turso::setup_turso(turso_path).await?;
    Ok(Databases { sqlite, mysql, turso })
}

impl DbEngine {
    pub async fn prepare_schema(&self) -> Result<()> {
        match self {
            DbEngine::MySql(pool) => mysql::prepare_schema(pool).await,
            DbEngine::Sqlite(pool) => sqlite::prepare_schema(pool).await,
            DbEngine::Turso(conn) => turso::prepare_schema(conn).await,
        }
    }

    pub async fn execute_uniform(&self, sql: &str, params: &[Param]) -> Result<()> {
        match self {
            DbEngine::MySql(pool) => mysql::execute(pool, sql, params).await,
            DbEngine::Sqlite(pool) => sqlite::execute(pool, sql, params).await,
            DbEngine::Turso(conn) => turso::execute(conn, sql, params).await,
        }
    }

    pub async fn fetch_counter(&self, stable_key: i64) -> Result<i64> {
        match self {
            DbEngine::MySql(pool) => mysql::fetch_counter(pool, stable_key).await,
            DbEngine::Sqlite(pool) => sqlite::fetch_counter(pool, stable_key).await,
            DbEngine::Turso(conn) => turso::fetch_counter(conn, stable_key).await,
        }
    }
}
