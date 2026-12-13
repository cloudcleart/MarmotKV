# Benchmark Run Report: `20261212_035428_smoke`

## 1. Environment & Configuration

- **Profile**: `smoke` (`Controlled`)
- **OS**: Darwin 27.2.0 (macos, aarch64)
- **CPU**: Apple M1 (8 logical cores)
- **Memory**: 8.0 GiB
- **Rust / Cargo**: `rustc 1.89.0 (29483883e 2025-08-04)` / `cargo 1.89.0 (c24e10642 2025-06-23)`
- **Git Commit**: `251b4b8b8417` (dirty: true, build: `release`)
- **Dataset**: `N = 10000`, `M = 10000`, `scan_ops = 1000`, `L = 100`, `key = 16B`, `value = 128B`, `seed = 42`, `threads = 1`, `repetitions = 1`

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
| fillrandom | fjall | 1/1 | 201648.8 | 0.00% | 29.04 | 4.87 | 4.38 | 8.00 | 15.09 | 15.09 | 117.4 | - | PASSED |
| fillrandom | marmotkv | 1/1 | 441870.1 | 0.00% | 63.63 | 2.15 | 1.62 | 2.46 | 18.59 | 18.59 | 272.4 | - | PASSED |
| fillrandom | rocksdb | 1/1 | 140168.7 | 0.00% | 20.18 | 7.05 | 6.21 | 11.01 | 17.97 | 17.97 | 404.2 | - | PASSED |
| fillseq | fjall | 1/1 | 234820.1 | 0.00% | 33.81 | 4.17 | 3.92 | 6.88 | 11.34 | 11.34 | 72.9 | - | PASSED |
| fillseq | marmotkv | 1/1 | 525867.2 | 0.00% | 75.72 | 1.79 | 1.21 | 1.62 | 18.38 | 18.38 | 390.9 | - | PASSED |
| fillseq | rocksdb | 1/1 | 157345.9 | 0.00% | 22.66 | 6.27 | 5.58 | 9.88 | 15.71 | 15.71 | 197.0 | - | PASSED |
| overwrite | fjall | 1/1 | 130361.5 | 0.00% | 18.77 | 7.51 | 6.42 | 12.17 | 34.66 | 34.66 | 211.8 | - | PASSED |
| overwrite | marmotkv | 1/1 | 680528.6 | 0.00% | 98.00 | 1.39 | 1.04 | 1.42 | 12.96 | 12.96 | 197.9 | - | PASSED |
| overwrite | rocksdb | 1/1 | 112671.5 | 0.00% | 16.22 | 8.77 | 8.04 | 12.17 | 19.76 | 19.76 | 578.0 | - | PASSED |
| readmissing | fjall | 1/1 | 5235489.7 | 0.00% | 83.77 | 0.13 | 0.12 | 0.17 | 0.25 | 0.25 | 4.2 | - | PASSED |
| readmissing | marmotkv | 1/1 | 525030.8 | 0.00% | 8.40 | 1.79 | 1.21 | 1.71 | 17.09 | 17.09 | 190.6 | - | PASSED |
| readmissing | rocksdb | 1/1 | 1295532.6 | 0.00% | 20.73 | 0.67 | 0.58 | 0.67 | 2.21 | 2.21 | 57.0 | - | PASSED |
| readrandom | fjall | 1/1 | 862329.2 | 0.00% | 124.18 | 1.05 | 0.75 | 1.54 | 6.25 | 6.25 | 218.9 | - | PASSED |
| readrandom | marmotkv | 1/1 | 153167.7 | 0.00% | 22.06 | 6.39 | 4.79 | 8.00 | 39.17 | 39.17 | 1001.5 | - | PASSED |
| readrandom | rocksdb | 1/1 | 268069.9 | 0.00% | 38.60 | 3.55 | 3.17 | 4.29 | 8.29 | 8.29 | 333.6 | - | PASSED |
| scanrandom | fjall | 1/1 | 32491.9 | 0.00% | 467.88 | 30.67 | 26.38 | 52.61 | 79.30 | 79.30 | 281.9 | 3249188.5 | PASSED |
| scanrandom | marmotkv | 1/1 | 25754.1 | 0.00% | 370.86 | 38.69 | 37.76 | 41.60 | 90.69 | 90.69 | 439.3 | 2575411.3 | PASSED |
| scanrandom | rocksdb | 1/1 | 29665.5 | 0.00% | 427.18 | 33.60 | 31.47 | 47.01 | 55.68 | 55.68 | 120.8 | 2966552.2 | PASSED |

> **Latency Quantile Note**: `P99 Median (µs)` is the median of each repetition's P99 latency; `P99 Pooled (µs)` is computed by merging all per-operation HdrHistograms across valid repetitions into a single pooled distribution.

## 4. Relative Throughput Ratios (MarmotKV / Baseline, > 1.0x means MarmotKV is faster)

| Workload | MarmotKV OPS | vs Fjall (OPS ratio) | vs RocksDB (OPS ratio) | P99 Ratio vs Fjall (lower is better) | P99 Ratio vs RocksDB (lower is better) |
|---|---:|---:|---:|---:|---:|
| fillrandom | 441870.1 | 2.19x | 3.15x | 1.23x | 1.03x |
| fillseq | 525867.2 | 2.24x | 3.34x | 1.62x | 1.17x |
| overwrite | 680528.6 | 5.22x | 6.04x | 0.37x | 0.66x |
| readmissing | 525030.8 | 0.10x | 0.41x | 68.35x | 7.74x |
| readrandom | 153167.7 | 0.18x | 0.57x | 6.27x | 4.72x |
| scanrandom | 25754.1 | 0.79x | 0.87x | 1.14x | 1.63x |
