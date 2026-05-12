# MySQL vs SQLite with sqlx (Rust)

This repo benchmarks **MySQL 8** vs **SQLite (WAL mode)** via `sqlx` under high concurrency.

## What this tries to optimize

- SQLite:
  - WAL journal mode
  - `synchronous = NORMAL`
  - large mmap/cache pragmas
- MySQL (Docker Compose):
  - larger InnoDB buffer pool
  - reduced fsync pressure (`innodb_flush_log_at_trx_commit=2`, `sync_binlog=0`)
  - higher max connections

These are benchmark-oriented settings. They are not all appropriate for every production durability profile.

## Run

1. Start MySQL:

```bash
docker compose up -d
```

2. Build and run benchmark:

```bash
cargo run --release -- \
  --mysql-url mysql://root:root@127.0.0.1:3306/bench \
  --sqlite-path ./bench.sqlite \
  --seed-rows 200000 \
  --operations 300000 \
  --concurrency 64 \
  --payload-bytes 1024
```

If `--concurrency` is omitted, it defaults to `max(16, cpu_count * 4)`.

## Output

Each DB gets 3 phases:

- `insert`: write-heavy growth workload
- `point-read`: key lookups
- `update`: in-place counter updates

Reported metrics:

- throughput (`ops/s`)
- p50 latency (ms)
- p95 latency (ms)

Example output line:

```text
 sqlite | point-read  ops=300000 time=1.98s throughput=151322.14 ops/s p50=0.180ms p95=1.740ms
```

## Notes for fair comparison

- Run on local machine with minimal background load.
- Use `cargo run --release` only.
- Repeat at least 3 runs and compare medians.
- Keep the same `seed_rows`, `operations`, `payload_bytes`, and `concurrency` between runs.
