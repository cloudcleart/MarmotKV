use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use rocksdb::{
    BlockBasedOptions, Cache, DB, DBCompactionStyle, DBCompressionType, Options,
    WaitForCompactOptions, WriteOptions,
};

use crate::config::{
    BenchmarkConfig, CompactionMode, CompressionMode, EngineKind, EngineProfileMode,
};
use crate::engine::{
    BacklogSnapshot, EffectiveEngineConfig, EngineDiagnostics, KvEngine, ScanVisitor,
    StabilizationReport,
};

pub const ROCKSDB_VERSION: &str = "0.24.0 (rocksdb 10.4.2)";

pub struct RocksDbEngine {
    db: DB,
    write_opts: WriteOptions,
    wal_enabled: bool,
    effective: EffectiveEngineConfig,
}

impl RocksDbEngine {
    pub fn open(path: &Path, config: &BenchmarkConfig) -> Result<Self> {
        let mut params = BTreeMap::new();
        let mut notes = Vec::new();
        let mut opts = Options::default();
        opts.create_if_missing(true);
        let mut write_opts = WriteOptions::default();

        let (wal_enabled, sync_per_write, comparability) = match config.engine_mode {
            EngineProfileMode::Default => {
                params.insert("block_size_bytes".into(), "4096 (RocksDB default)".into());
                params.insert(
                    "memtable_size_bytes".into(),
                    "67108864 (64 MiB RocksDB default)".into(),
                );
                params.insert(
                    "max_write_buffer_number".into(),
                    "2 (RocksDB default)".into(),
                );
                params.insert(
                    "block_cache_bytes".into(),
                    "33554432 (32 MiB RocksDB default)".into(),
                );
                params.insert("compression".into(), "Snappy (RocksDB default)".into());
                params.insert("kv_separation".into(), "disabled (BlobDB off)".into());
                params.insert("bloom_filter".into(), "disabled (RocksDB default)".into());
                params.insert("compaction".into(), "Leveled (RocksDB default)".into());
                params.insert("wal_enabled".into(), "true".into());
                params.insert("sync_per_write".into(), "false".into());
                params.insert("background_threads".into(), "2 (RocksDB default)".into());
                notes.push(
                    "Native RocksDB Options::default() (64 MiB write buffer, Snappy compression, no Bloom filter by default).".to_string(),
                );
                (true, false, "default_profile".to_string())
            }
            EngineProfileMode::Controlled => {
                if config.engine.kv_separation == Some(true) {
                    bail!("controlled benchmark adapter keeps RocksDB BlobDB disabled");
                }

                let block_size = config.engine.block_size.unwrap_or(4096);
                let memtable_size = config.engine.memtable_size.unwrap_or(16 * 1024 * 1024);
                let block_cache_size = config.engine.block_cache_size.unwrap_or(128 * 1024 * 1024);
                let max_wb = config.engine.max_write_buffer_number.unwrap_or(4);
                let wal_enabled = config.engine.wal.unwrap_or(true);
                let sync_per_write = config.engine.sync_per_write.unwrap_or(false);
                let bloom_bits = config.engine.bloom_bits_per_key.unwrap_or(10);
                let bg_jobs = config.engine.background_threads.unwrap_or(2);

                let compression = match config
                    .engine
                    .compression
                    .unwrap_or(CompressionMode::Disabled)
                {
                    CompressionMode::Disabled => DBCompressionType::None,
                    CompressionMode::Lz4 => DBCompressionType::Lz4,
                    CompressionMode::Snappy => DBCompressionType::Snappy,
                    CompressionMode::Zstd => DBCompressionType::Zstd,
                };

                let compaction_mode = config.engine.compaction.unwrap_or(CompactionMode::Leveled);
                match compaction_mode {
                    CompactionMode::Leveled => {
                        opts.set_compaction_style(DBCompactionStyle::Level);
                        opts.set_level_zero_file_num_compaction_trigger(4);
                        opts.set_max_bytes_for_level_base(64 * 1024 * 1024);
                        opts.set_max_bytes_for_level_multiplier(10.0);
                        opts.set_level_compaction_dynamic_level_bytes(true);
                    }
                    CompactionMode::Tiered => {
                        opts.set_compaction_style(DBCompactionStyle::Universal);
                    }
                    CompactionMode::None => {
                        opts.set_disable_auto_compactions(true);
                    }
                }

                opts.set_write_buffer_size(memtable_size);
                opts.set_max_write_buffer_number(max_wb as i32);
                opts.set_target_file_size_base(memtable_size as u64);
                opts.set_compression_type(compression);
                opts.set_max_background_jobs(bg_jobs as i32);

                let mut bb = BlockBasedOptions::default();
                bb.set_block_size(block_size);
                let cache = Cache::new_lru_cache(block_cache_size);
                bb.set_block_cache(&cache);
                if bloom_bits > 0 {
                    bb.set_bloom_filter(f64::from(bloom_bits), false);
                }
                opts.set_block_based_table_factory(&bb);

                write_opts.disable_wal(!wal_enabled);
                write_opts.set_sync(sync_per_write);

                params.insert("block_size_bytes".into(), block_size.to_string());
                params.insert("memtable_size_bytes".into(), memtable_size.to_string());
                params.insert("target_sst_size_bytes".into(), memtable_size.to_string());
                params.insert("max_write_buffer_number".into(), max_wb.to_string());
                params.insert("block_cache_bytes".into(), block_cache_size.to_string());
                params.insert("compression".into(), format!("{compression:?}"));
                params.insert("kv_separation".into(), "disabled (BlobDB off)".into());
                params.insert(
                    "bloom_filter".into(),
                    if bloom_bits > 0 {
                        format!("{bloom_bits} bits/key (full filter)")
                    } else {
                        "disabled".into()
                    },
                );
                params.insert(
                    "compaction".into(),
                    format!(
                        "{} (l0_trigger=4, level_base=64MiB, multiplier=10, dynamic_level_bytes=true)",
                        compaction_mode.as_str()
                    ),
                );
                params.insert("wal_enabled".into(), wal_enabled.to_string());
                params.insert("sync_per_write".into(), sync_per_write.to_string());
                params.insert("manual_wal_flush".into(), "false".into());
                params.insert(
                    "background_threads".into(),
                    format!("{bg_jobs} max_background_jobs"),
                );

                notes.push(
                    "With wal_enabled=true, sync_per_write=false, and manual_wal_flush=false, each put writes to WAL and flushes to OS Page Cache (write() syscall), matching Fjall but stronger than MarmotKV's userspace BufWriter.".to_string(),
                );
                notes.push(
                    "Includes full write stall/stop backpressure on L0 buildup (slowdown=20, stop=36) and immutable memtable saturation.".to_string(),
                );
                notes.push(
                    "Compiled via C++ FFI (librocksdb-sys 0.17.3 / RocksDB 10.4.2); scan() uses raw_iterator() to stream slices without per-entry Rust heap allocations.".to_string(),
                );
                (
                    wal_enabled,
                    sync_per_write,
                    "partially_comparable".to_string(),
                )
            }
        };

        let db = DB::open(&opts, path)?;

        let durability_on_put = if !wal_enabled {
            "in_memory_only (WAL disabled)".to_string()
        } else if sync_per_write {
            "fsync_per_write (WriteOptions::set_sync(true))".to_string()
        } else {
            "os_page_cache (WAL appended and flushed via write() syscall on every put/delete)"
                .to_string()
        };

        params.insert(
            "transaction_semantics".into(),
            "non-transactional DB (atomic single-op sequence numbers)".into(),
        );
        params.insert("write_batch_size".into(), "1 (single-op API)".into());

        let effective = EffectiveEngineConfig {
            engine: EngineKind::RocksDb.as_str().to_string(),
            engine_version: ROCKSDB_VERSION.to_string(),
            profile_mode: format!("{:?}", config.engine_mode).to_lowercase(),
            comparability,
            durability_on_put,
            parameters: params,
            notes,
        };

        Ok(Self {
            db,
            write_opts,
            wal_enabled,
            effective,
        })
    }

    fn prop_u64(&self, name: &str) -> Option<u64> {
        self.db.property_int_value(name).ok().flatten()
    }

    fn snapshot_backlog(&self) -> BacklogSnapshot {
        let imm = self
            .prop_u64("rocksdb.num-immutable-mem-table")
            .map(|v| v as usize);
        let l0 = self
            .prop_u64("rocksdb.num-files-at-level0")
            .map(|v| v as usize);
        let running_comp = self
            .prop_u64("rocksdb.num-running-compactions")
            .map(|v| v as usize);
        let comp_pending = self.prop_u64("rocksdb.compaction-pending").map(|v| v > 0);
        let running_flushes = self.prop_u64("rocksdb.num-running-flushes").unwrap_or(0);
        let sst_bytes = self.prop_u64("rocksdb.total-sst-files-size");
        let total_sst_files = self.db.live_files().ok().map(|f| f.len());

        BacklogSnapshot {
            pending_memtables: imm,
            l0_files: l0,
            total_sst_files,
            active_compactions: running_comp,
            compaction_pending: comp_pending,
            disk_bytes: sst_bytes,
            note: format!(
                "imm={:?}, l0={:?}, total_ssts={:?}, running_flushes={}, running_compactions={:?}, compaction_pending={:?}",
                imm, l0, total_sst_files, running_flushes, running_comp, comp_pending
            ),
        }
    }
}

impl KvEngine for RocksDbEngine {
    fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.db.put_opt(key, value, &self.write_opts)?;
        Ok(())
    }

    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.db.get(key)?)
    }

    fn delete(&self, key: &[u8]) -> Result<()> {
        self.db.delete_opt(key, &self.write_opts)?;
        Ok(())
    }

    fn scan(&self, start_key: &[u8], limit: usize, visitor: ScanVisitor<'_>) -> Result<usize> {
        if limit == 0 {
            return Ok(0);
        }
        let mut iter = self.db.raw_iterator();
        iter.seek(start_key);
        let mut count = 0usize;
        while iter.valid() && count < limit {
            if let Some((k, v)) = iter.item() {
                visitor(k, v)?;
                count += 1;
            }
            if count < limit {
                iter.next();
            }
        }
        iter.status()?;
        Ok(count)
    }

    fn sync(&self) -> Result<()> {
        if self.wal_enabled {
            self.db.flush_wal(true)?;
        } else {
            self.db.flush()?;
        }
        Ok(())
    }

    fn close(self: Box<Self>) -> Result<()> {
        if self.wal_enabled {
            self.db.flush_wal(true)?;
        }
        drop(self.db);
        Ok(())
    }

    fn diagnostics(&self) -> Option<&dyn EngineDiagnostics> {
        Some(self)
    }
}

impl EngineDiagnostics for RocksDbEngine {
    fn engine_kind(&self) -> EngineKind {
        EngineKind::RocksDb
    }

    fn engine_version(&self) -> String {
        ROCKSDB_VERSION.to_string()
    }

    fn effective_config(&self) -> EffectiveEngineConfig {
        self.effective.clone()
    }

    fn stabilize(&self, timeout: Duration) -> Result<StabilizationReport> {
        let start = Instant::now();
        self.db.flush()?;
        let mut wait_opts = WaitForCompactOptions::default();
        wait_opts.set_flush(true);
        // RocksDB native WaitForCompact waits for queued flush + compaction work to finish.
        self.db.wait_for_compact(&wait_opts)?;
        let backlog = self.snapshot_backlog();
        let settled = start.elapsed() <= timeout
            && backlog.active_compactions.unwrap_or(0) == 0
            && !backlog.compaction_pending.unwrap_or(false);
        Ok(StabilizationReport {
            settled,
            elapsed_ms: start.elapsed().as_millis() as u64,
            backlog_after: backlog,
            note: "RocksDB flush() + wait_for_compact() completed".to_string(),
        })
    }

    fn backlog_snapshot(&self) -> BacklogSnapshot {
        self.snapshot_backlog()
    }
}
