# Benchmark Run Report: `twitter_trace_controlled`

## 1. Environment & Configuration

- **Profile**: `twitter_trace` (`Controlled`)
- **OS**: Darwin 27.2.0 (macos, aarch64)
- **CPU**: Apple M1 (8 logical cores)
- **Memory**: 8.0 GiB
- **Rust / Cargo**: `rustc 1.89.0 (29483883e 2025-08-04)` / `cargo 1.89.0 (c24e10642 2025-06-23)`
- **Git Commit**: `9670f63d1a05` (dirty: true, build: `release`)
- **Dataset & Workload Parameters**: `N = 1000000`, `M = 1000000`, `scan_ops = 10000`, `max_scan_len = 100`, `val_range = 64..=512B`, `zipf_theta = 0.99`, `trace_warmup = 20%`, `seed = 42`, `threads = 1`, `repetitions = 3`

## 2. Effective Engine Configurations & Fairness Notes

### `fjall` (`2.11.2`) — Comparability: `partially_comparable`

- **Durability on Put**: os_page_cache (journal BufWriter flushed via PersistMode::Buffer on every put/delete)
- Fjall 2.11.2 selected for MSRV compatibility with local rustc 1.89.0 (fjall 3.x requires rustc >= 1.90.0).
- With manual_journal_persist=false, every insert/remove flushes the 8 KiB journal BufWriter to OS Page Cache (write() syscall), matching RocksDB WAL durability but stronger than MarmotKV's userspace-buffered WAL.
- Shared block cache (quick_cache) caches both data and index blocks within the configured byte budget.
- Write backpressure active: slows/halts foreground writers on L0 run buildup (>=20 / >=32) or write buffer saturation.

### `marmotkv` (`0.2.0`) — Comparability: `partially_comparable`

- **Durability on Put**: userspace_bufwriter_8KiB (no flush() per put; synced on memtable freeze)
- WAL uses an 8 KiB userspace BufWriter without per-write flush(); put() returns while data is in userspace buffer (not OS Page Cache), unlike Fjall/RocksDB which flush to OS Page Cache per write.
- Memtable freeze (force_freeze_memtable) synchronously runs wal.sync_all() + MANIFEST fsync + dir fsync on the foreground writer thread, causing periodic tail latency spikes.
- No foreground write stall/backpressure: burst writes can accumulate immutable memtables faster than the 1-flush-per-50ms background ticker.
- Block cache is entry-counted (32768 decoded blocks ≈ 128 MiB data payload plus Block Vec/Arc overhead).
- MVCC is always enabled (serializable=false -> Snapshot Isolation); every get() creates a Transaction and LsmIterator.

### `rocksdb` (`0.24.0 (rocksdb 10.4.2)`) — Comparability: `partially_comparable`

- **Durability on Put**: os_page_cache (WAL appended and flushed via write() syscall on every put/delete)
- With wal_enabled=true, sync_per_write=false, and manual_wal_flush=false, each put writes to WAL and flushes to OS Page Cache (write() syscall), matching Fjall but stronger than MarmotKV's userspace BufWriter.
- Includes full write stall/stop backpressure on L0 buildup (slowdown=20, stop=36) and immutable memtable saturation.
- Compiled via C++ FFI (librocksdb-sys 0.17.3 / RocksDB 10.4.2); scan() uses raw_iterator() to stream slices without per-entry Rust heap allocations.

## 3. Summary Results

| Workload | Engine | Valid | OPS (Median) | OPS CV | MB/s (Median) | Avg (µs) | P50 (µs) | P95 (µs) | P99 Median (µs) | P99 Pooled (µs) | Max (µs) | Entries/s | Status |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| twitter-c12 | fjall | 3/3 | 113693.5 | 4.45% | 136.46 | 8.56 | 2.38 | 10.84 | 23.05 | 23.50 | 77987.8 | - | PASSED |
| twitter-c12 | marmotkv | 3/3 | 111594.3 | 14.40% | 133.94 | 8.69 | 1.00 | 16.09 | 41.09 | 39.26 | 94634.0 | - | PASSED |
| twitter-c12 | rocksdb | 3/3 | 188841.9 | 4.48% | 226.65 | 5.07 | 3.92 | 9.67 | 17.63 | 18.96 | 121569.3 | - | PASSED |
| twitter-c48 | fjall | 3/3 | 549923.7 | 1.76% | 43.15 | 1.76 | 1.79 | 2.96 | 6.29 | 6.25 | 25968.6 | - | PASSED |
| twitter-c48 | marmotkv | 3/3 | 474751.3 | 3.26% | 37.25 | 2.04 | 1.25 | 5.17 | 8.29 | 8.21 | 37060.6 | - | PASSED |
| twitter-c48 | rocksdb | 3/3 | 338991.5 | 3.14% | 26.60 | 2.88 | 2.96 | 5.17 | 7.79 | 7.88 | 9306.1 | - | PASSED |
| twitter-c52 | fjall | 3/3 | 1271408.2 | 2.27% | 55.29 | 0.73 | 0.54 | 2.12 | 2.88 | 2.88 | 9789.4 | - | PASSED |
| twitter-c52 | marmotkv | 3/3 | 1135149.8 | 1.93% | 49.36 | 0.83 | 0.71 | 1.25 | 3.04 | 3.04 | 837.1 | - | PASSED |
| twitter-c52 | rocksdb | 3/3 | 900233.5 | 4.17% | 39.15 | 1.05 | 0.75 | 3.83 | 4.50 | 5.04 | 853.5 | - | PASSED |

> **Latency Quantile Note**: `P99 Median (µs)` is the median of each repetition's P99 latency; `P99 Pooled (µs)` is computed by merging all per-operation HdrHistograms across valid repetitions into a single pooled distribution.

## 4. Relative Throughput Ratios (MarmotKV / Baseline, > 1.0x means MarmotKV is faster)

| Workload | MarmotKV OPS | vs Fjall (OPS ratio) | vs RocksDB (OPS ratio) | P99 Ratio vs Fjall (lower is better) | P99 Ratio vs RocksDB (lower is better) |
|---|---:|---:|---:|---:|---:|
| twitter-c12 | 111594.3 | 0.98x | 0.59x | 1.78x | 2.33x |
| twitter-c48 | 474751.3 | 0.86x | 1.40x | 1.32x | 1.06x |
| twitter-c52 | 1135149.8 | 0.89x | 1.26x | 1.06x | 0.68x |
