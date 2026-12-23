use std::collections::BTreeMap;
use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use mini_lsm::{
    CompactionOptions, LeveledCompactionOptions, LsmStorageOptions, MiniLsm, StorageIterator,
    TieredCompactionOptions,
};

use crate::config::{
    BenchmarkConfig, CompactionMode, CompressionMode, EngineKind, EngineProfileMode,
};
use crate::engine::{
    BacklogSnapshot, EffectiveEngineConfig, EngineDiagnostics, KvEngine, ScanVisitor,
    StabilizationReport,
};

pub const MARMOTKV_VERSION: &str = "0.2.0";

pub struct MarmotKvEngine {
    inner: Arc<MiniLsm>,
    sync_per_write: bool,
    effective: EffectiveEngineConfig,
}

impl MarmotKvEngine {
    pub fn open(path: &Path, config: &BenchmarkConfig) -> Result<Self> {
        let mut params = BTreeMap::new();
        let mut notes = Vec::new();

        let (options, block_cache_blocks, sync_per_write, comparability) = match config.engine_mode
        {
            EngineProfileMode::Default => {
                // MarmotKV does not expose a production Default impl on LsmStorageOptions;
                // use the CLI baseline with WAL enabled for durable comparison.
                let opts = LsmStorageOptions {
                    block_size: 4096,
                    target_sst_size: 2 << 20, // 2 MiB
                    num_memtable_limit: 3,
                    compaction_options: CompactionOptions::Leveled(LeveledCompactionOptions {
                        level_size_multiplier: 2,
                        level0_file_num_compaction_trigger: 2,
                        max_levels: 4,
                        base_level_size_mb: 128,
                    }),
                    enable_wal: true,
                    serializable: false,
                };
                notes.push(
                    "Default baseline mirrors MarmotKV CLI defaults (2 MiB target_sst_size, 3 memtable limit, leveled compaction, 1024-block cache ≈ 4 MiB) with WAL enabled.".to_string(),
                );
                (opts, 1024u64, false, "default_profile".to_string())
            }
            EngineProfileMode::Controlled => {
                if let Some(comp) = config.engine.compression
                    && comp != CompressionMode::Disabled
                {
                    bail!(
                        "marmotkv does not support block compression ({}); only 'disabled' is supported",
                        comp.as_str()
                    );
                }
                if config.engine.kv_separation == Some(true) {
                    bail!("marmotkv does not support KV separation");
                }
                if let Some(bits) = config.engine.bloom_bits_per_key
                    && bits != 10
                {
                    bail!(
                        "marmotkv hardcodes 1% FPR (~10 bits/key) Bloom filters; requested {} bits/key is unsupported",
                        bits
                    );
                }

                let block_size = config.engine.block_size.unwrap_or(4096);
                let memtable_size = config.engine.memtable_size.unwrap_or(16 * 1024 * 1024);
                let block_cache_size = config.engine.block_cache_size.unwrap_or(128 * 1024 * 1024);
                let block_cache_blocks = (block_cache_size / block_size).max(1) as u64;
                let max_wb = config.engine.max_write_buffer_number.unwrap_or(4);
                let enable_wal = config.engine.wal.unwrap_or(true);
                let sync_per_write = config.engine.sync_per_write.unwrap_or(false);
                let compaction_mode = config.engine.compaction.unwrap_or(CompactionMode::Leveled);

                let compaction_options = match compaction_mode {
                    CompactionMode::Leveled => {
                        CompactionOptions::Leveled(LeveledCompactionOptions {
                            level_size_multiplier: 10,
                            level0_file_num_compaction_trigger: 4,
                            max_levels: 4,
                            base_level_size_mb: 64,
                        })
                    }
                    CompactionMode::Tiered => CompactionOptions::Tiered(TieredCompactionOptions {
                        num_tiers: 4,
                        max_size_amplification_percent: 200,
                        size_ratio: 1,
                        min_merge_width: 2,
                        max_merge_width: None,
                    }),
                    CompactionMode::None => CompactionOptions::NoCompaction,
                };

                if let Some(bg) = config.engine.background_threads
                    && bg != 2
                {
                    notes.push(format!(
                        "Requested background_threads={bg}, but marmotkv hardcodes 1 flush thread + 1 compaction thread (50ms polling ticker)."
                    ));
                }

                notes.push(
                    "WAL uses an 8 KiB userspace BufWriter without per-write flush(); put() returns while data is in userspace buffer (not OS Page Cache), unlike Fjall/RocksDB which flush to OS Page Cache per write.".to_string(),
                );
                notes.push(
                    "Memtable freeze (force_freeze_memtable) synchronously runs wal.sync_all() + MANIFEST fsync + dir fsync on the foreground writer thread, causing periodic tail latency spikes.".to_string(),
                );
                notes.push(
                    "No foreground write stall/backpressure: burst writes can accumulate immutable memtables faster than the 1-flush-per-50ms background ticker.".to_string(),
                );
                notes.push(format!(
                    "Block cache is entry-counted ({block_cache_blocks} decoded blocks ≈ {} MiB data payload plus offsets and shared ownership overhead).",
                    block_cache_size / (1024 * 1024)
                ));
                notes.push(
                    "Standalone get() pins an MVCC snapshot and searches SST blocks directly. The benchmark adapter copies the returned bytes into a Vec.".to_string(),
                );

                let opts = LsmStorageOptions {
                    block_size,
                    target_sst_size: memtable_size,
                    num_memtable_limit: max_wb,
                    compaction_options,
                    enable_wal,
                    serializable: false,
                };
                (
                    opts,
                    block_cache_blocks,
                    sync_per_write,
                    "partially_comparable".to_string(),
                )
            }
        };

        let inner = if config.engine_mode == EngineProfileMode::Default {
            MiniLsm::open(path, options.clone())?
        } else {
            MiniLsm::open_with_block_cache_capacity(path, options.clone(), block_cache_blocks)?
        };

        let durability_on_put = if !options.enable_wal {
            "in_memory_only (WAL disabled)".to_string()
        } else if sync_per_write {
            "fsync_per_write (adapter calls sync() after each put/delete)".to_string()
        } else {
            "userspace_bufwriter_8KiB (no flush() per put; synced on memtable freeze)".to_string()
        };

        params.insert(
            "block_cache_backend".into(),
            mini_lsm::internal::BLOCK_CACHE_BACKEND.into(),
        );
        params.insert("block_size_bytes".into(), options.block_size.to_string());
        params.insert(
            "memtable_size_bytes".into(),
            options.target_sst_size.to_string(),
        );
        params.insert(
            "target_sst_size_bytes".into(),
            options.target_sst_size.to_string(),
        );
        params.insert(
            "num_memtable_limit".into(),
            options.num_memtable_limit.to_string(),
        );
        params.insert(
            "block_cache_capacity_blocks".into(),
            block_cache_blocks.to_string(),
        );
        params.insert(
            "block_cache_approx_bytes".into(),
            (block_cache_blocks * options.block_size as u64).to_string(),
        );
        params.insert("compression".into(), "disabled (prefix-key only)".into());
        params.insert("kv_separation".into(), "disabled (unsupported)".into());
        params.insert(
            "bloom_filter".into(),
            "1% FPR (~10 bits/key, FarmHash32)".into(),
        );
        params.insert(
            "compaction".into(),
            format!("{:?}", options.compaction_options),
        );
        params.insert("wal_enabled".into(), options.enable_wal.to_string());
        params.insert("sync_per_write".into(), sync_per_write.to_string());
        params.insert("userspace_wal_buffer_bytes".into(), "8192".into());
        params.insert(
            "background_threads".into(),
            "2 (1 flush + 1 compaction, 50ms polling ticker)".into(),
        );
        params.insert(
            "transaction_semantics".into(),
            "MVCC Snapshot Isolation (always on, serializable=false)".into(),
        );
        params.insert("write_batch_size".into(), "1 (single-op API)".into());

        let effective = EffectiveEngineConfig {
            engine: EngineKind::MarmotKv.as_str().to_string(),
            engine_version: MARMOTKV_VERSION.to_string(),
            profile_mode: format!("{:?}", config.engine_mode).to_lowercase(),
            comparability,
            durability_on_put,
            parameters: params,
            notes,
        };

        Ok(Self {
            inner,
            sync_per_write,
            effective,
        })
    }

    fn snapshot_backlog(&self) -> BacklogSnapshot {
        let stats = self.inner.storage_stats();
        let levels_desc = stats
            .level_sst_counts
            .iter()
            .map(|(lvl, cnt)| format!("L{lvl}={cnt}"))
            .collect::<Vec<_>>()
            .join(",");
        BacklogSnapshot {
            pending_memtables: Some(stats.imm_memtable_count),
            l0_files: Some(stats.l0_sst_count),
            total_sst_files: Some(stats.total_sst_count),
            active_compactions: None,
            compaction_pending: Some(stats.compaction_pending),
            disk_bytes: Some(stats.total_sst_bytes),
            note: format!(
                "active_mem={}B, imm={}, L0={}, levels=[{}], compaction_pending={}",
                stats.active_memtable_bytes,
                stats.imm_memtable_count,
                stats.l0_sst_count,
                levels_desc,
                stats.compaction_pending
            ),
        }
    }
}

impl KvEngine for MarmotKvEngine {
    fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.inner.put(key, value)?;
        if self.sync_per_write {
            self.inner.sync()?;
        }
        Ok(())
    }

    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.inner.get(key)?.map(|b| b.to_vec()))
    }

    fn delete(&self, key: &[u8]) -> Result<()> {
        self.inner.delete(key)?;
        if self.sync_per_write {
            self.inner.sync()?;
        }
        Ok(())
    }

    fn scan(&self, start_key: &[u8], limit: usize, visitor: ScanVisitor<'_>) -> Result<usize> {
        if limit == 0 {
            return Ok(0);
        }
        let mut iter = self
            .inner
            .scan(Bound::Included(start_key), Bound::Unbounded)?;
        let mut count = 0usize;
        while iter.is_valid() && count < limit {
            visitor(iter.key(), iter.value())?;
            count += 1;
            if count < limit {
                iter.next()?;
            }
        }
        Ok(count)
    }

    fn sync(&self) -> Result<()> {
        self.inner.sync()
    }

    fn close(self: Box<Self>) -> Result<()> {
        self.inner.close()
    }

    fn diagnostics(&self) -> Option<&dyn EngineDiagnostics> {
        Some(self)
    }
}

impl EngineDiagnostics for MarmotKvEngine {
    fn engine_kind(&self) -> EngineKind {
        EngineKind::MarmotKv
    }

    fn engine_version(&self) -> String {
        MARMOTKV_VERSION.to_string()
    }

    fn effective_config(&self) -> EffectiveEngineConfig {
        self.effective.clone()
    }

    fn stabilize(&self, timeout: Duration) -> Result<StabilizationReport> {
        let start = Instant::now();
        // Flush active and immutable memtables deterministically without racing the background worker.
        self.inner.flush_all()?;

        let mut stable_ticks = 0usize;
        while start.elapsed() < timeout {
            let stats = self.inner.storage_stats();
            if stats.imm_memtable_count == 0 && !stats.compaction_pending {
                stable_ticks += 1;
                if stable_ticks >= 2 {
                    let backlog = self.snapshot_backlog();
                    return Ok(StabilizationReport {
                        settled: true,
                        elapsed_ms: start.elapsed().as_millis() as u64,
                        backlog_after: backlog,
                        note: "all memtables flushed and no compaction task pending".to_string(),
                    });
                }
            } else {
                stable_ticks = 0;
            }
            std::thread::sleep(Duration::from_millis(50));
        }

        let backlog = self.snapshot_backlog();
        Ok(StabilizationReport {
            settled: false,
            elapsed_ms: start.elapsed().as_millis() as u64,
            backlog_after: backlog,
            note: "stabilization timeout reached while background compaction still pending"
                .to_string(),
        })
    }

    fn backlog_snapshot(&self) -> BacklogSnapshot {
        self.snapshot_backlog()
    }
}
