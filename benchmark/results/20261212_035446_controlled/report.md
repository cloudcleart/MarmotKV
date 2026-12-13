# Benchmark Run Report: `20261212_035446_controlled`

## 1. Environment & Configuration

- **Profile**: `controlled` (`Controlled`)
- **OS**: Darwin 27.2.0 (macos, aarch64)
- **CPU**: Apple M1 (8 logical cores)
- **Memory**: 8.0 GiB
- **Rust / Cargo**: `rustc 1.89.0 (29483883e 2025-08-04)` / `cargo 1.89.0 (c24e10642 2025-06-23)`
- **Git Commit**: `251b4b8b8417` (dirty: true, build: `release`)
- **Dataset**: `N = 1000000`, `M = 1000000`, `scan_ops = 10000`, `L = 100`, `key = 16B`, `value = 128B`, `seed = 42`, `threads = 1`, `repetitions = 5`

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
| fillrandom | fjall | 5/5 | 153950.9 | 24.67% | 22.17 | 6.38 | 5.21 | 8.58 | 15.29 | 14.54 | 91488.3 | - | PASSED |
| fillrandom | marmotkv | 5/5 | 338806.1 | 17.56% | 48.79 | 2.83 | 2.00 | 4.13 | 17.92 | 19.76 | 46825.5 | - | PASSED |
| fillrandom | rocksdb | 5/5 | 94525.8 | 20.37% | 13.61 | 10.45 | 9.38 | 15.01 | 26.51 | 25.84 | 11141.1 | - | PASSED |
| fillseq | fjall | 5/5 | 205132.2 | 22.78% | 29.54 | 4.78 | 3.92 | 6.38 | 12.13 | 12.75 | 34308.1 | - | PASSED |
| fillseq | marmotkv | 5/5 | 547741.5 | 14.59% | 78.87 | 1.72 | 1.00 | 1.54 | 17.55 | 18.13 | 67633.2 | - | PASSED |
| fillseq | rocksdb | 5/5 | 115642.8 | 7.41% | 16.65 | 8.53 | 7.38 | 12.75 | 22.51 | 22.75 | 20725.8 | - | PASSED |
| overwrite | fjall | 5/5 | 140451.2 | 10.54% | 20.22 | 6.99 | 5.71 | 9.29 | 19.38 | 18.43 | 30375.9 | - | PASSED |
| overwrite | marmotkv | 5/5 | 311503.9 | 29.42% | 44.86 | 3.09 | 2.12 | 4.29 | 19.68 | 23.14 | 132775.9 | - | PASSED |
| overwrite | rocksdb | 5/5 | 94346.9 | 10.22% | 13.59 | 10.47 | 9.29 | 15.67 | 31.26 | 36.06 | 24641.5 | - | PASSED |
| readmissing | fjall | 5/5 | 2411791.5 | 19.98% | 38.59 | 0.35 | 0.25 | 0.50 | 0.83 | 0.92 | 6246.4 | - | PASSED |
| readmissing | marmotkv | 5/5 | 506128.2 | 3.92% | 8.10 | 1.88 | 1.67 | 2.33 | 8.42 | 8.34 | 5074.9 | - | PASSED |
| readmissing | rocksdb | 5/5 | 1076107.5 | 20.04% | 17.22 | 0.84 | 0.75 | 1.00 | 3.67 | 3.50 | 12861.4 | - | PASSED |
| readrandom | fjall | 5/5 | 262682.3 | 16.67% | 37.83 | 3.69 | 2.33 | 10.63 | 18.30 | 18.02 | 10592.3 | - | PASSED |
| readrandom | marmotkv | 5/5 | 122257.3 | 8.87% | 17.61 | 8.05 | 7.13 | 10.42 | 14.63 | 15.42 | 66289.7 | - | PASSED |
| readrandom | rocksdb | 5/5 | 225614.3 | 3.31% | 32.49 | 4.30 | 3.67 | 7.71 | 10.67 | 10.42 | 17006.6 | - | PASSED |
| scanrandom | fjall | 5/5 | 17367.4 | 19.10% | 250.09 | 57.42 | 51.81 | 83.39 | 144.38 | 156.03 | 3803.1 | 1736744.0 | PASSED |
| scanrandom | marmotkv | 5/5 | 29787.7 | 16.21% | 428.94 | 33.45 | 31.89 | 41.50 | 65.86 | 87.61 | 5525.5 | 2978772.5 | PASSED |
| scanrandom | rocksdb | 5/5 | 17226.1 | 57.06% | 248.06 | 57.88 | 53.22 | 79.68 | 147.84 | 509.95 | 229113.9 | 1722613.6 | PASSED |

> **Latency Quantile Note**: `P99 Median (µs)` is the median of each repetition's P99 latency; `P99 Pooled (µs)` is computed by merging all per-operation HdrHistograms across valid repetitions into a single pooled distribution.

## 4. Relative Throughput Ratios (MarmotKV / Baseline, > 1.0x means MarmotKV is faster)

| Workload | MarmotKV OPS | vs Fjall (OPS ratio) | vs RocksDB (OPS ratio) | P99 Ratio vs Fjall (lower is better) | P99 Ratio vs RocksDB (lower is better) |
|---|---:|---:|---:|---:|---:|
| fillrandom | 338806.1 | 2.20x | 3.58x | 1.17x | 0.68x |
| fillseq | 547741.5 | 2.67x | 4.74x | 1.45x | 0.78x |
| overwrite | 311503.9 | 2.22x | 3.30x | 1.02x | 0.63x |
| readmissing | 506128.2 | 0.21x | 0.47x | 10.11x | 2.30x |
| readrandom | 122257.3 | 0.47x | 0.54x | 0.80x | 1.37x |
| scanrandom | 29787.7 | 1.72x | 1.73x | 0.46x | 0.45x |
