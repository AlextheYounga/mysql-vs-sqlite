# MySQL vs SQLite Benchmarking (Rust/sqlx)

This repository benchmarks **MySQL 8** against **SQLite (WAL mode)** using `sqlx` under high concurrency. The main question is simple: what happens if we put a simple queue in front of SQLite writes instead of letting many tasks fight over the database at once?

## 🚀 Quick Start

### 1. Start MySQL
```bash
docker compose up -d
```

### 2. Run Benchmark
```bash
cargo run --release -- \
  --mysql-url mysql://root:root@127.0.0.1:3306/bench \
  --sqlite-path ./bench.sqlite \
  --seed-rows 200000 \
  --operations 300000 \
  --concurrency 128 \
  --payload-bytes 1024
```
*Note: `--concurrency` defaults to `max(16, cpu_count * 4)` if omitted.*

---

## 🛠 Optimized Configurations

Both databases are tuned for high-throughput benchmarking. **Warning:** These settings prioritize performance over maximum durability.

| Database | Optimizations |
| :--- | :--- |
| **SQLite** | WAL Mode, `synchronous = NORMAL`, Large MMAP/Cache Pragma, **Queue in front of writes** |
| **MySQL** | Large InnoDB Buffer Pool, `innodb_flush_log_at_trx_commit = 2`, `sync_binlog = 0` |

---

## 📊 Performance Insights: Putting a Queue in Front of SQLite

The main change in this repo is straightforward: instead of letting many concurrent tasks write to SQLite directly, we put a queue in front of SQLite and let one writer handle those requests in batches.

In plain English, this means:

- many tasks can still submit work at the same time
- SQLite itself sees a more orderly stream of writes
- less time is wasted on write lock contention

### Key Takeaways
- **Throughput Boost**: SQLite write throughput increased by up to **72%**.
- **Tail Latency**: p95 write latency dropped by **44%**, smoothing out contention spikes.
- **Latency Trade-off**: p50 latency increased because writes now spend a little time waiting in the queue.
- **Read Stability**: Read performance remained stable, as the queue only targets writes.

### Before vs. After Queue (128 Concurrency)

#### SQLite Performance Delta
| Phase | Throughput | p50 Latency | p95 Latency |
| :--- | :--- | :--- | :--- |
| **Insert** | **+71.8%** | +3674.8% | **-44.2%** |
| **Update** | **+19.8%** | +3913.6% | +6.5% |
| **Point-read**| -2.6% | +0.9% | +4.1% |

#### Raw benchmark output

<details>
<summary><b>View Raw Benchmark Data</b></summary>

**Before Queue**
```text
 sqlite | insert      ops=300000 time=50.04s throughput=5995.75 ops/s p50=0.143ms p95=78.611ms
 sqlite | point-read  ops=300000 time=3.03s throughput=99149.59 ops/s p50=1.165ms p95=2.409ms
 sqlite | update      ops=300000 time=31.74s throughput=9451.18 ops/s p50=0.103ms p95=53.493ms
  mysql | insert      ops=300000 time=22.27s throughput=13474.00 ops/s p50=4.008ms p95=39.786ms
  mysql | point-read  ops=300000 time=5.12s throughput=58591.13 ops/s p50=2.105ms p95=3.261ms
  mysql | update      ops=300000 time=13.39s throughput=22404.25 ops/s p50=3.238ms p95=5.729ms
```

**After Queue**
```text
 sqlite | insert      ops=300000 time=29.13s throughput=10299.92 ops/s p50=5.398ms p95=43.848ms
 sqlite | point-read  ops=300000 time=3.11s throughput=96595.46 ops/s p50=1.175ms p95=2.507ms
 sqlite | update      ops=300000 time=26.49s throughput=11323.68 ops/s p50=4.137ms p95=56.972ms
  mysql | insert      ops=300000 time=21.75s throughput=13793.99 ops/s p50=3.621ms p95=38.416ms
  mysql | point-read  ops=300000 time=4.90s throughput=61221.08 ops/s p50=2.025ms p95=3.055ms
  mysql | update      ops=300000 time=12.58s throughput=23841.09 ops/s p50=3.111ms p95=5.422ms
```
</details>

### Head-to-Head: MySQL vs. SQLite (After Queue)

| Phase | SQLite | MySQL | Relative Performance |
| :--- | :--- | :--- | :--- |
| **Insert** | 10,300 ops/s | 13,794 ops/s | **MySQL is 1.34x faster** |
| **Point-read**| 96,595 ops/s | 61,221 ops/s | **SQLite is 1.58x faster** |
| **Update** | 11,324 ops/s | 23,841 ops/s | **MySQL is 2.11x faster** |

---

## 📝 Benchmark Details

### Phases
- **`insert`**: lots of new rows being written.
- **`point-read`**: many single-row lookups by key.
- **`update`**: many updates to existing rows.

### Fairness Guidelines
- Run on a quiet machine with minimal background load.
- Always use `--release` builds.
- Compare medians across multiple runs for consistency.
