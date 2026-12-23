# MarmotKV Storage Engine Benchmark Framework

<p><strong>English</strong> | <a href="README.zh-CN.md">简体中文</a></p>

An extensible, reproducible, and quantitative benchmark framework for embedded LSM-tree key-value storage engines. It establishes a real-dataset performance baseline for **MarmotKV** (local crate `mini-lsm`) and compares it under controlled configurations against **Fjall** (modern Rust LSM-tree engine) and **RocksDB** (industrial C++ reference via `rust-rocksdb`).

Rather than relying on fixed-length uniform synthetic keys, this framework evaluates engines using **two complementary real-world public dataset suites**:

1. **Suite 1 — Tranco Top 1M + YCSB A–F (Zipfian $\theta = 0.99$)**: Real internet domains from the Tranco Top 1M list stored as reversed-domain keys (e.g. `com.github.api`) paired with verifiable variable-length values (`64–512 B`), covering YCSB Load and standard Workloads A–F.
2. **Suite 2 — Twitter Production Cache Trace Replay (OSDI '20)**: Direct replay of production Memcached traces (`cluster052`, `cluster048`, `cluster012`), preserving real key skew, variable value sizes (up to 20 KiB+), mixed read/write/delete timelines, and cache hit/miss dynamics, verified end-to-end by an exact per-key oracle.

---

## 1. Architecture

Dependencies remain strictly one-directional: `benchmark` depends on storage engines, while the core engine (`mini-lsm`) has zero dependency on `benchmark`.

```text
benchmark/
├── Cargo.toml                         # Cargo feature isolation: marmotkv / fjall / rocksdb
├── README.md                          # Framework documentation (English, this file)
├── README.zh-CN.md                    # Framework documentation (Simplified Chinese)
├── PERFORMANCE_ANALYSIS.md            # Empirical performance analysis report & charts
├── configs/
│   ├── smoke.toml                     # Fast end-to-end verification (9 workloads, 1 rep)
│   ├── tranco_ycsb.toml               # Suite 1: Tranco 1M + YCSB Load & A–F (3 reps)
│   └── twitter_trace.toml             # Suite 2: Twitter c52/c48/c12 1M-op replay (3 reps)
├── datasets/                          # Local public dataset cache (gitignored)
│   ├── tranco/top-1m.csv              # Tranco Top 1M Domains (22 MB, 1,000,000 domains)
│   └── twitter/                       # First 1M requests per Twitter Cache Trace cluster
│       ├── cluster052.csv             # 92% read / 7% write / 1% delete (hot low-cardinality)
│       ├── cluster048.csv             # 53% read / 47% write (high-churn small objects)
│       └── cluster012.csv             # 20% read / 80% write (large-value write-heavy)
├── scripts/
│   ├── download_datasets.sh           # Download & verify all public datasets
│   ├── run_benchmark.sh               # Release runner with macOS Apple Clang C++17 env fix
│   └── plot.py                        # Anthropic-blog-style chart generator (PNG + SVG)
├── src/
│   ├── main.rs                        # CLI entry point (clap + TOML overrides)
│   ├── lib.rs                         # Library exports
│   ├── config.rs                      # Configuration schema, WorkloadKind, validation
│   ├── runner.rs                      # Lifecycle orchestration, engine rotation, drain tracking
│   ├── engine/
│   │   ├── mod.rs                     # Unified KvEngine & EngineDiagnostics traits
│   │   ├── factory.rs                 # EngineFactory construction & version metadata
│   │   ├── marmotkv.rs                # MarmotKV adapter
│   │   ├── fjall.rs                   # Fjall 2.11.2 adapter
│   │   └── rocksdb.rs                 # RocksDB 0.24.0 (10.4.2) adapter
│   ├── workload/
│   │   ├── mod.rs                     # WorkloadPlan / PreparedState dispatcher
│   │   ├── zipf.rs                    # Gray/YCSB Zipfian + Latest RNG & verifiable values
│   │   ├── tranco.rs                  # Tranco 1M reversed-domain loader & insert keys
│   │   ├── ycsb.rs                    # YCSB Load and A–F execution & verification
│   │   └── twitter.rs                 # Twitter trace parser, key interning, exact oracle
│   ├── metrics/
│   │   ├── mod.rs
│   │   ├── collector.rs               # Nanosecond HdrHistogram (3 sigfigs) collector
│   │   └── result.rs                  # Raw/Summary records, median & pooled quantiles
│   └── reporter/
│       ├── mod.rs
│       ├── console.rs                 # Aligned console summary tables
│       ├── csv.rs                     # raw.csv / summary.csv serialization
│       └── report.rs                  # environment.json / engine_configs.json / report.md
├── tests/
│   └── integration.rs                 # 12 unit & integration acceptance tests
└── results/<run_id>/                  # Per-run artifacts (CSV, JSON, report, PNG/SVG charts)
```

---

## 2. Unified Engine Interface & Feature Isolation

Core traits are defined in [src/engine/mod.rs](src/engine/mod.rs):

- **`KvEngine`**: All workloads program exclusively against this trait:
  - `put(key, value)` / `get(key) -> Option<Vec<u8>>` / `delete(key)`
  - `scan(start_key, limit, visitor)` (streaming callback to avoid materializing full KV vectors)
  - `sync()` / `close()`
- **`EngineDiagnostics`**: Optional extension trait exposing `effective_config()`, `stabilize(timeout)`, and `backlog_snapshot()` for fairness auditing and background backlog visibility without leaking engine internals into `KvEngine`.
- **Cargo Features**:
  - `default = ["marmotkv", "fjall", "rocksdb"]`
  - Compile MarmotKV benchmarks standalone without Fjall or C++ RocksDB via `--no-default-features --features marmotkv`.

---

## 3. Public Dataset Suites & Workloads

### Suite 1: Tranco Top 1M + YCSB A–F (`configs/tranco_ycsb.toml`)

- **Real Keys**: 1,000,000 domains from Tranco Top 1M (`top-1m.csv`), converted to **reversed-domain keys** (e.g., `api.github.com` → `com.github.api`, avg length 13 B) to preserve long shared prefixes and realistic hierarchical lexicographical locality.
- **Verifiable Variable-Length Values**: Deterministic skewed lengths in `[64, 512]` bytes (avg ~212 B) filled with pseudo-random bytes from `ChaCha8Rng` keyed by `(key_hash, seed, version)` to prevent artificial compression bias. Values with `len >= 16` embed an 8-byte self-describing version header for $O(1)$ validation during `YCSB-E` scans as well as exact byte-level verification on point reads.
- **Access Skew & Reproducibility**: Standard Gray et al. / YCSB `ScrambledZipfian` ($\theta = 0.99$) and `Latest` distributions (`YCSB-D`). All three engines execute the exact same sequence from `seed = 42`, verified via a 64-bit `sequence_digest`.

| Workload | Mix | Distribution | Default Scale (`tranco_ycsb.toml`) | Focus |
| --- | --- | --- | --- | --- |
| `ycsb-load` | 100% Insert | Sequential load of 1M domains | $N = 1,000,000$ | Bulk ingest, MemTable freezes, flush/compaction backlog |
| `ycsb-a` | 50% Read / 50% Update | Zipfian ($\theta = 0.99$) | $N = 1M, M = 1M$ | Update-heavy hotspot workload (session store) |
| `ycsb-b` | 95% Read / 5% Update | Zipfian ($\theta = 0.99$) | $N = 1M, M = 1M$ | Read-mostly hotspot workload (metadata/tagging) |
| `ycsb-c` | 100% Read | Zipfian ($\theta = 0.99$) | $N = 1M, M = 1M$ | Pure hotspot point lookup & block cache efficiency |
| `ycsb-d` | 95% Read / 5% Insert | Latest (read newest) | $N = 1M, M = 1M$ | Temporal locality & active MemTable hit path |
| `ycsb-e` | 95% Scan ($1..100$) / 5% Insert | Zipfian start key | $N = 1M, M = 20,000$ | Short range scans over clustered domain prefixes |
| `ycsb-f` | 50% Read / 50% RMW | Zipfian ($\theta = 0.99$) | $N = 1M, M = 1M$ | Read-Modify-Write latency & hot-key overwrites |

### Suite 2: Twitter Production Cache Trace Replay (`configs/twitter_trace.toml`)

- **Real Production Traces**: Official Twitter OSDI '20 Memcached traces (`twitter/cache-trace`), using the first **1,000,000** requests from 3 contrasting production clusters:
  - **`twitter-c52`**: Read-dominated (92.2% read / 7.0% write / 0.8% delete; 255,333 unique keys; avg 22 B key / 127 B value; high cold-read miss rate stressing Bloom filters and fast negative lookups).
  - **`twitter-c48`**: Balanced read/write (52.7% read / 47.3% write; 757,740 unique keys; avg 44 B key / 69 B value; high-cardinality small-object churn).
  - **`twitter-c12`**: Write-heavy large values (~20% read / ~80% write; 797,001 unique keys; avg 44 B key / 1,013 B value, max > 20 KiB; **960 MB** logical traffic in 800k measured ops stressing WAL, flush, and compaction throughput).
- **Replay Protocol & Exact Oracle**:
  - First **20% (200,000 ops)** run untimed as state warm-in followed by background stabilization; remaining **80% (800,000 ops)** are timed.
  - Memcached op mapping: `get`/`gets` → `get`; `set`/`add`/`replace`/`cas`/`append`/`prepend`/`incr`/`decr` → `put`; `delete` → `delete`.
  - Write value sizes are clamped to `[1, 65535]` (matching MarmotKV's `u16` WAL value length and empty-value tombstone convention).
  - `TwitterOracle` tracks exact liveness, version, and expected length for every key and validates every hit, miss, and payload byte across all three engines.

---

## 4. Metrics & Benchmark Lifecycle

### Metrics

- **OPS**: $\text{Total Operations} / \text{Elapsed Seconds}$ (wall-clock duration of the timed phase).
- **MB/s (Logical Bandwidth)**: $\text{Total Logical Bytes} / \text{Elapsed Seconds} / 1{,}000{,}000$ (decimal MB/s, distinct from physical disk I/O).
  - Writes/inserts/updates: `key.len() + value.len()`; read hits: `key.len() + value.len()`; read misses & deletes: `key.len()`; scans: sum of returned `key.len() + value.len()`.
- **Entries/s**: Logical KV entries returned per second in `ycsb-e`.
- **Per-Operation Latency (µs)**: Measured with `std::time::Instant` (nanoseconds) into `HdrHistogram` (3 significant digits), reporting `Avg`, `P50`, `P95`, `P99`, and `Max`.
  - Aggregated summaries strictly separate **`P99(med)`** (median of per-repetition P99s) from **`P99(pool)`** (overall P99 over pooled histograms) and report `CV(%)`.
- **Background Drain Tracking (`post_drain_seconds` & `backlog_after_run`)**: Captured immediately after stopping foreground measurement so uncompacted write backlogs are transparently disclosed alongside foreground OPS.

### Lifecycle

Every `(Engine, Workload, Repetition)` runs in an isolated temporary directory, with engine execution order rotated across repetitions (`[M, F, R]` → `[F, R, M]` → `[R, M, F]`) to minimize thermal and cache ordering bias:

1. Generate deterministic `WorkloadPlan` and log `sequence_digest`
2. Create isolated DB directory and open engine (untimed)
3. Preload (Tranco 1M) or Trace Warm-in (20%) + stabilize background tasks (untimed)
4. Reset `MetricsCollector` and start measurement
5. Execute workload with online correctness validation (timed)
6. Stop measurement, snapshot `backlog_after_run`, and measure `post_drain_seconds`
7. Close engine, delete temporary DB directory, and emit `raw.csv`, `summary.csv`, `environment.json`, `engine_configs.json`, and `report.md`

> **Measurement Overhead Note**: Each foreground operation brackets the engine call with `Instant::now()` and records into `HdrHistogram` (~30–50 ns on Apple M1), and the benchmark loop performs in-memory value verification / oracle updates. Because all three engines share the exact same harness loop, relative ratios are unbiased, though sub-microsecond operations (e.g. `twitter-c52` P50 ≈ 0.5–0.7 µs) include a small constant harness floor.

---

## 5. Fairness Audit & Documented Engine Differences

In `controlled` mode, target parameters are aligned to: `block_size = 4 KiB`, `memtable_size = 16 MiB`, `block_cache_size = 128 MiB`, `compression = disabled`, `kv_separation = disabled`, `compaction = leveled`, `wal = true`, `sync_per_write = false`, `bloom_bits_per_key = 10`, and `background_threads = 2`.

All non-alignable engine differences are verified from source and logged in `engine_configs.json` (never silently ignored):

| Mechanism / Parameter | MarmotKV (`0.2.0`) | Fjall (`2.11.2`) | RocksDB (`0.24.0` / `10.4.2`) | Impact on Results |
| --- | --- | --- | --- | --- |
| **WAL Durability (`wal=true, sync=false`)** | 8 KiB userspace `BufWriter<File>`, no `flush()` per `put()`; synchronous `fsync` on MemTable freeze | OS `write()` to OS Page Cache per `put()` | OS `write()` to OS Page Cache per `put()` | MarmotKV avoids per-write syscalls (higher normal write speed, up to 8 KiB loss on process crash) but incurs 15–95 ms Max spikes on synchronous freeze `fsync` |
| **Write Backpressure (Stall)** | None (unbounded immutable MemTable / L0 backlog) | Backpressure (`max_write_buffer_size` + L0 throttle) | Full L0 slowdown/stop & write-buffer stall | Write-heavy suites (`ycsb-load`, `twitter-c12`) must be evaluated together with `post_drain_seconds` and drained overall OPS |
| **Background Scheduling** | Hardcoded 1 Flush + 1 Compaction thread, 50 ms ticker | `worker_threads = 2` (event-driven) | `max_background_jobs = 2` (event-driven) | MarmotKV falls behind under sustained large-value write amplification (`twitter-c12`) |
| **Fjall Version** | — | Pinned `2.11.2` (MSRV 1.76) | — | Local toolchain is `rustc 1.89.0`; `fjall 3.x` requires `rustc >= 1.90.0` |
| **Point-Lookup Path** | Standalone `get()` pins an Arc snapshot and searches compressed SST blocks directly | Dedicated non-transactional point-read fast path + `quick_cache` | Dedicated C++ `DBImpl::GetImpl` fast path | [Point-read throughput and P99](point_lookup/README.md) |

---

## 6. Quick Start & Commands

### Step 1: Download Public Datasets

```bash
bash benchmark/scripts/download_datasets.sh
```

Downloads and verifies `tranco/top-1m.csv` and `twitter/cluster{052,048,012}.csv` (~190 MB total under `benchmark/datasets/`, gitignored).

### Step 2: Build & Run Tests

Compile MarmotKV-only (no Fjall/RocksDB dependency):

```bash
cargo check -p benchmark --no-default-features --features marmotkv --all-targets
```

Run all 12 unit and integration acceptance tests (on macOS with stale `/usr/local/include` C headers, see `scripts/run_benchmark.sh` for clean Apple Clang flags):

```bash
cargo test -p benchmark
```

### Step 3: Run Benchmarks

Use [scripts/run_benchmark.sh](scripts/run_benchmark.sh) (automatically configures Apple Clang C++17 include order on macOS):

```bash
# 1. Fast smoke verification (3 engines × 9 workloads × 1 rep, ~12s)
ENGINE=all CONFIG=benchmark/configs/smoke.toml benchmark/scripts/run_benchmark.sh

# 2. Suite 1: Tranco Top 1M + YCSB Load & A–F (3 engines × 7 workloads × 3 reps = 63 runs)
ENGINE=all CONFIG=benchmark/configs/tranco_ycsb.toml benchmark/scripts/run_benchmark.sh --run-id tranco_ycsb_controlled

# 3. Suite 2: Twitter Production Cache Trace Replay (3 engines × 3 clusters × 3 reps = 27 runs)
ENGINE=all CONFIG=benchmark/configs/twitter_trace.toml benchmark/scripts/run_benchmark.sh --run-id twitter_trace_controlled

# 4. Run selected workloads on MarmotKV only
ENGINE=marmotkv CONFIG=benchmark/configs/tranco_ycsb.toml \
  benchmark/scripts/run_benchmark.sh --benchmarks ycsb-c,ycsb-e --repetitions 1
```

### Step 4: Generate Charts (PNG + SVG)

```bash
python3 benchmark/scripts/plot.py benchmark/results/tranco_ycsb_controlled
python3 benchmark/scripts/plot.py benchmark/results/twitter_trace_controlled
```

Outputs 5 PNG + SVG chart pairs per run directory (`01_throughput_ops`, `02_bandwidth_mbs`, `03_latency_quantiles`, `04_relative_vs_fjall`, `05_relative_vs_rocksdb`).

---

## 7. Extending the Framework

### Adding a New Storage Engine

1. Add the optional dependency and Cargo feature in `benchmark/Cargo.toml`.
2. Implement `KvEngine` (and optionally `EngineDiagnostics`) in `benchmark/src/engine/<engine>.rs`.
3. Register the engine in `EngineKind` (`src/config.rs`) and `EngineFactory` (`src/engine/factory.rs`).
4. Add its display name and palette mapping in `scripts/plot.py`.

### Adding a New Workload

1. Add a variant and CLI parser token to `WorkloadKind` in `src/config.rs`.
2. Implement deterministic plan generation, execution, and validation under `src/workload/`, and wire it into `WorkloadPlan`, `prepare_workload`, and `execute_workload` in `src/workload/mod.rs`.
3. Register it in the target TOML config and `WORKLOAD_ORDER` / `WORKLOAD_LABELS` in `scripts/plot.py`.
