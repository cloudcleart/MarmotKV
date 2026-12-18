# Benchmark Run Report: `tranco_ycsb_controlled`

## 1. Environment & Configuration

- **Profile**: `tranco_ycsb` (`Controlled`)
- **OS**: Darwin 27.2.0 (macos, aarch64)
- **CPU**: Apple M1 (8 logical cores)
- **Memory**: 8.0 GiB
- **Rust / Cargo**: `rustc 1.89.0 (29483883e 2025-08-04)` / `cargo 1.89.0 (c24e10642 2025-06-23)`
- **Git Commit**: `9670f63d1a05` (dirty: true, build: `release`)
- **Dataset & Workload Parameters**: `N = 1000000`, `M = 1000000`, `scan_ops = 20000`, `max_scan_len = 100`, `val_range = 64..=512B`, `zipf_theta = 0.99`, `trace_warmup = 20%`, `seed = 42`, `threads = 1`, `repetitions = 3`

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
| ycsb-a | fjall | 3/3 | 267795.1 | 3.31% | 65.28 | 3.55 | 2.33 | 7.92 | 12.26 | 12.50 | 44662.8 | - | PASSED |
| ycsb-a | marmotkv | 3/3 | 172086.2 | 3.63% | 41.95 | 5.60 | 3.42 | 14.88 | 21.34 | 20.88 | 46006.3 | - | PASSED |
| ycsb-a | rocksdb | 3/3 | 255173.1 | 3.74% | 62.20 | 3.72 | 3.92 | 6.54 | 9.96 | 9.42 | 4800.5 | - | PASSED |
| ycsb-b | fjall | 3/3 | 403631.2 | 10.66% | 98.21 | 2.27 | 1.33 | 7.33 | 10.58 | 10.09 | 4118.5 | - | PASSED |
| ycsb-b | marmotkv | 3/3 | 227208.9 | 2.35% | 55.29 | 4.16 | 4.17 | 6.08 | 7.67 | 7.88 | 13787.1 | - | PASSED |
| ycsb-b | rocksdb | 3/3 | 387267.9 | 19.11% | 94.23 | 2.36 | 1.54 | 5.58 | 8.96 | 9.09 | 43876.4 | - | PASSED |
| ycsb-c | fjall | 3/3 | 509579.7 | 3.33% | 124.05 | 1.77 | 1.25 | 6.17 | 7.71 | 7.63 | 2168.8 | - | PASSED |
| ycsb-c | marmotkv | 3/3 | 251209.7 | 5.51% | 61.15 | 3.74 | 3.67 | 5.33 | 7.29 | 7.13 | 4436.0 | - | PASSED |
| ycsb-c | rocksdb | 3/3 | 438540.5 | 9.18% | 106.76 | 2.07 | 1.79 | 4.00 | 4.92 | 5.25 | 4407.3 | - | PASSED |
| ycsb-d | fjall | 3/3 | 446571.5 | 5.22% | 104.90 | 2.07 | 1.08 | 7.21 | 10.01 | 9.96 | 25493.5 | - | PASSED |
| ycsb-d | marmotkv | 3/3 | 358281.7 | 30.62% | 84.16 | 2.61 | 1.71 | 5.71 | 7.67 | 11.96 | 13926.4 | - | PASSED |
| ycsb-d | rocksdb | 3/3 | 477141.4 | 6.37% | 112.09 | 1.93 | 1.00 | 5.21 | 7.00 | 7.29 | 1096.7 | - | PASSED |
| ycsb-e | fjall | 3/3 | 37028.0 | 9.69% | 407.05 | 26.90 | 23.76 | 57.18 | 87.81 | 94.40 | 2517.0 | 1799763.3 | PASSED |
| ycsb-e | marmotkv | 3/3 | 43440.9 | 23.40% | 477.55 | 22.94 | 23.09 | 36.38 | 42.24 | 52.86 | 2447.4 | 2111465.1 | PASSED |
| ycsb-e | rocksdb | 3/3 | 50274.1 | 12.36% | 552.67 | 19.80 | 18.80 | 37.76 | 44.32 | 56.13 | 6512.6 | 2443598.2 | PASSED |
| ycsb-f | fjall | 3/3 | 214009.4 | 10.44% | 78.17 | 4.44 | 2.83 | 10.38 | 14.26 | 15.38 | 26411.0 | - | PASSED |
| ycsb-f | marmotkv | 3/3 | 88390.0 | 13.55% | 32.28 | 11.04 | 8.80 | 18.80 | 37.63 | 39.94 | 31572.0 | - | PASSED |
| ycsb-f | rocksdb | 3/3 | 172555.6 | 48.20% | 63.03 | 5.51 | 4.83 | 11.42 | 25.42 | 112.51 | 329252.9 | - | PASSED |
| ycsb-load | fjall | 3/3 | 241847.1 | 30.40% | 54.78 | 3.95 | 2.58 | 5.33 | 10.21 | 16.51 | 115998.7 | - | PASSED |
| ycsb-load | marmotkv | 3/3 | 498942.1 | 7.37% | 113.02 | 1.83 | 1.04 | 2.50 | 8.21 | 8.50 | 55148.5 | - | PASSED |
| ycsb-load | rocksdb | 3/3 | 203400.1 | 4.58% | 46.07 | 4.71 | 4.13 | 6.58 | 9.84 | 10.50 | 15638.5 | - | PASSED |

> **Latency Quantile Note**: `P99 Median (µs)` is the median of each repetition's P99 latency; `P99 Pooled (µs)` is computed by merging all per-operation HdrHistograms across valid repetitions into a single pooled distribution.

## 4. Relative Throughput Ratios (MarmotKV / Baseline, > 1.0x means MarmotKV is faster)

| Workload | MarmotKV OPS | vs Fjall (OPS ratio) | vs RocksDB (OPS ratio) | P99 Ratio vs Fjall (lower is better) | P99 Ratio vs RocksDB (lower is better) |
|---|---:|---:|---:|---:|---:|
| ycsb-a | 172086.2 | 0.64x | 0.67x | 1.74x | 2.14x |
| ycsb-b | 227208.9 | 0.56x | 0.59x | 0.72x | 0.86x |
| ycsb-c | 251209.7 | 0.49x | 0.57x | 0.95x | 1.48x |
| ycsb-d | 358281.7 | 0.80x | 0.75x | 0.77x | 1.09x |
| ycsb-e | 43440.9 | 1.17x | 0.86x | 0.48x | 0.95x |
| ycsb-f | 88390.0 | 0.41x | 0.51x | 2.64x | 1.48x |
| ycsb-load | 498942.1 | 2.06x | 2.45x | 0.80x | 0.83x |
