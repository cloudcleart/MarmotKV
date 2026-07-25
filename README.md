# Mini LSM

A standalone Rust implementation of an embedded LSM-tree key-value storage engine.

## Project origin

This project is derived from [skyzh/mini-lsm](https://github.com/skyzh/mini-lsm),
the Mini-LSM teaching project created by Alex Chi. This repository reorganizes,
completes, and streamlines the original code for continued learning and development.

## Features

- Concurrent skip-list memtables
- WAL and manifest-based recovery
- Block-based SST files with checksums, prefix compression, and Bloom filters
- Simple leveled, dynamic leveled, and tiered compaction
- MVCC snapshot reads, transactions, watermark-based garbage collection, and optional serializable validation

## Build and test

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

The implementation is located in `mini-lsm/src`. Tests remain alongside the source under
`mini-lsm/src/tests`.

## License

Licensed under the [Apache License 2.0](LICENSE).
