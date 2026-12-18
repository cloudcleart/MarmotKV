<h1><img src="diagrams/marmotkv-logo.svg" alt="MarmotKV logo" width="38" height="38" align="absmiddle" />&nbsp;&nbsp;MarmotKV</h1>

<p><strong>English</strong> | <a href="README.zh-CN.md">简体中文</a></p>

A standalone Rust implementation of an embedded LSM-tree key-value storage engine
with MVCC, multi-strategy compaction, batch crash recovery, and graceful shutdown.

> **Upstream attribution**: Derived from [skyzh/mini-lsm](https://github.com/skyzh/mini-lsm),
> the Mini-LSM project created by Alex Chi (`skyzh`). This repository reorganizes,
> completes, and streamlines the engine with full compaction strategies, MVCC
> transactions, graceful shutdown lifecycle management, unified test suites, and a
> real-dataset benchmark framework.

## Architecture

![MarmotKV architecture](diagrams/architecture.svg)

The public Rust API is exported from `mini-lsm/src/lib.rs`. The engine is organized by responsibility:

- [db](mini-lsm/src/db/) coordinates reads, writes, recovery, compaction, and transactions.
- [table](mini-lsm/src/table/) builds and reads SSTs, including their blocks, Bloom filters, and block cache.
- [internal_key.rs](mini-lsm/src/internal_key.rs) defines versioned keys and their sort order.
- [iterators](mini-lsm/src/iterators/) defines the storage iterator interface and implements two-way and multi-way merges.
- [benchmark](benchmark/) provides a reproducible benchmark framework comparing MarmotKV against Fjall and RocksDB on real public datasets.

## Features

- **Storage Format & Read Path**: Lock-free skip-list memtables, prefix-compressed SST data blocks with binary-search offsets, FarmHash Bloom filters, block cache, per-block/metadata CRC32 checksums, and multi-way merge/concat iterators.
- **Multi-Strategy Compaction**: Unified `CompactionController` supporting Simple Leveled, Dynamic Leveled, and Tiered compaction, watermark-aware version pruning, tombstone cleanup, prefix compaction filters, and an offline compaction simulator.
- **MVCC & Transactions**: Snapshot isolation via monotonic commit/read timestamps, local write-set read-your-writes, watermark-driven safe GC, and optional Serializable optimistic conflict validation.
- **Crash Recovery & Graceful Lifecycle**: Atomic batch WAL (`length + payload + CRC32`) and `MANIFEST` (`JSON + CRC32`) replay, `Arc` state snapshot handoff for lock-free reads, and an explicit `Running → Closing → Closed` shutdown state machine.

## Build and Test

```bash
cargo build
cargo test
cargo clippy --workspace --all-targets
```

The optional task shortcut prints and runs the complete development checks:

```bash
cargo x check
# `cargo x scheck` is an equivalent compatibility alias.
```

## Run

Start the interactive key-value CLI:

```bash
cargo run --bin mini-lsm-cli
```

Run the compaction strategy simulator:

```bash
cargo run --bin compaction-simulator -- leveled
```

The engine implementation lives under `mini-lsm/src`, with integration and unit
tests under `mini-lsm/src/tests`.

## Benchmarks

The workspace includes a standalone [benchmark](benchmark/README.md) crate that evaluates **MarmotKV**, **Fjall** (Rust), and **RocksDB** (C++) under controlled parameters across two real-world public datasets:

1. **Tranco Top 1M + YCSB A–F** (`Zipfian θ = 0.99`, reversed-domain keys, verifiable variable-length values).
2. **Twitter Production Cache Trace Replay** (OSDI '20 `cluster052` / `cluster048` / `cluster012`, 1M requests per cluster with full per-key oracle verification).

Quick start:

```bash
# Download public datasets into benchmark/datasets/
bash benchmark/scripts/download_datasets.sh

# Run smoke verification across all 3 engines
ENGINE=all CONFIG=benchmark/configs/smoke.toml benchmark/scripts/run_benchmark.sh
```

See the [Benchmark Framework Guide](benchmark/README.md) ([中文指南](benchmark/README.zh-CN.md)) and the [Performance Analysis Report](benchmark/PERFORMANCE_ANALYSIS.md) for full methodology, fairness audit, charts, and empirical findings.

## License

Licensed under the [Apache License 2.0](LICENSE).
