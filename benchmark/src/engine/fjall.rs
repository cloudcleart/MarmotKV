use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use fjall::compaction::{Leveled, SizeTiered, Strategy};
use fjall::{
    CompressionType, Config, Keyspace, PartitionCreateOptions, PartitionHandle, PersistMode,
};

use crate::config::{
    BenchmarkConfig, CompactionMode, CompressionMode, EngineKind, EngineProfileMode,
};
use crate::engine::{
    BacklogSnapshot, EffectiveEngineConfig, EngineDiagnostics, KvEngine, ScanVisitor,
    StabilizationReport,
};

pub const FJALL_VERSION: &str = "2.11.2";

pub struct FjallEngine {
    keyspace: Keyspace,
    partition: PartitionHandle,
    sync_per_write: bool,
    effective: EffectiveEngineConfig,
}

impl FjallEngine {
    pub fn open(path: &Path, config: &BenchmarkConfig) -> Result<Self> {
        let mut params = BTreeMap::new();
        let mut notes = Vec::new();

        let (ks_config, part_opts, sync_per_write, comparability) = match config.engine_mode {
            EngineProfileMode::Default => {
                let ks_cfg = Config::new(path);
                let p_opts = PartitionCreateOptions::default();
                let default_workers = std::thread::available_parallelism()
                    .map(usize::from)
                    .unwrap_or(4)
                    .saturating_sub(1)
                    .clamp(1, 4);
                params.insert("block_size_bytes".into(), "4096".into());
                params.insert("memtable_size_bytes".into(), (16 * 1024 * 1024).to_string());
                params.insert(
                    "max_write_buffer_size_bytes".into(),
                    (64 * 1024 * 1024).to_string(),
                );
                params.insert("block_cache_bytes".into(), (32 * 1024 * 1024).to_string());
                params.insert("compression".into(), "lz4 (default)".into());
                params.insert("kv_separation".into(), "disabled (default)".into());
                params.insert("bloom_filter".into(), "10 bits/key (default)".into());
                params.insert("compaction".into(), "Leveled (default)".into());
                params.insert("wal_enabled".into(), "true (journal always on)".into());
                params.insert("sync_per_write".into(), "false".into());
                params.insert("manual_journal_persist".into(), "false".into());
                params.insert(
                    "background_threads".into(),
                    format!("{} flush + {} compaction", default_workers, default_workers),
                );
                notes.push(
                    "Fjall 2.11.2 selected for MSRV compatibility with local rustc 1.89.0 (fjall 3.x requires rustc >= 1.90.0).".to_string(),
                );
                (ks_cfg, p_opts, false, "default_profile".to_string())
            }
            EngineProfileMode::Controlled => {
                if config.engine.wal == Some(false) {
                    bail!(
                        "fjall 2.11 always writes to its journal and does not support disabling WAL (wal=false)"
                    );
                }
                if config.engine.kv_separation == Some(true) {
                    bail!("controlled benchmark adapter currently keeps kv_separation disabled");
                }

                let block_size = config.engine.block_size.unwrap_or(4096) as u32;
                let memtable_size = config.engine.memtable_size.unwrap_or(16 * 1024 * 1024) as u32;
                let block_cache_size =
                    config.engine.block_cache_size.unwrap_or(128 * 1024 * 1024) as u64;
                let max_wb = config.engine.max_write_buffer_number.unwrap_or(4) as u64;
                let max_write_buffer_bytes = (u64::from(memtable_size) * max_wb).max(1024 * 1024);
                let sync_per_write = config.engine.sync_per_write.unwrap_or(false);

                let compression = match config
                    .engine
                    .compression
                    .unwrap_or(CompressionMode::Disabled)
                {
                    CompressionMode::Disabled => CompressionType::None,
                    CompressionMode::Lz4 => CompressionType::Lz4,
                    other => bail!(
                        "fjall 2.11 does not support compression '{}' in this build (supported: disabled, lz4)",
                        other.as_str()
                    ),
                };

                let compaction_strategy =
                    match config.engine.compaction.unwrap_or(CompactionMode::Leveled) {
                        CompactionMode::Leveled => Strategy::Leveled(Leveled {
                            l0_threshold: 4,
                            target_size: memtable_size,
                            level_ratio: 10,
                        }),
                        CompactionMode::Tiered => Strategy::SizeTiered(SizeTiered {
                            base_size: memtable_size,
                            level_ratio: 4,
                        }),
                        CompactionMode::None => {
                            bail!(
                                "fjall 2.11 does not support disabling compaction (compaction=none)"
                            )
                        }
                    };

                let bloom_bits = config.engine.bloom_bits_per_key.unwrap_or(10);
                let bg_total = config.engine.background_threads.unwrap_or(2);
                let flush_workers = (bg_total / 2).max(1);
                let compaction_workers = bg_total.saturating_sub(flush_workers).max(1);

                // When sync_per_write=false, manual_journal_persist=false flushes journal BufWriter
                // to OS Page Cache on every insert/remove (matching RocksDB WAL behavior).
                // When sync_per_write=true, we set manual_journal_persist=true and call
                // keyspace.persist(PersistMode::SyncAll) explicitly after each write to avoid double flush.
                let ks_cfg = Config::new(path)
                    .cache_size(block_cache_size)
                    .max_write_buffer_size(max_write_buffer_bytes)
                    .flush_workers(flush_workers)
                    .compaction_workers(compaction_workers)
                    .manual_journal_persist(sync_per_write);

                let p_opts = PartitionCreateOptions::default()
                    .block_size(block_size)
                    .max_memtable_size(memtable_size)
                    .compression(compression)
                    .bloom_filter_bits(if bloom_bits == 0 {
                        None
                    } else {
                        Some(bloom_bits)
                    })
                    .compaction_strategy(compaction_strategy.clone())
                    .manual_journal_persist(sync_per_write);

                params.insert("block_size_bytes".into(), block_size.to_string());
                params.insert("memtable_size_bytes".into(), memtable_size.to_string());
                params.insert(
                    "max_write_buffer_size_bytes".into(),
                    max_write_buffer_bytes.to_string(),
                );
                params.insert("block_cache_bytes".into(), block_cache_size.to_string());
                params.insert("compression".into(), format!("{compression:?}"));
                params.insert("kv_separation".into(), "disabled".into());
                params.insert("bloom_filter".into(), format!("{bloom_bits} bits/key"));
                params.insert(
                    "compaction".into(),
                    format!("{compaction_strategy:?} (l0_threshold=4, target_size={memtable_size}, level_ratio=10)"),
                );
                params.insert("wal_enabled".into(), "true (journal always on)".into());
                params.insert("sync_per_write".into(), sync_per_write.to_string());
                params.insert("manual_journal_persist".into(), sync_per_write.to_string());
                params.insert(
                    "background_threads".into(),
                    format!("{flush_workers} flush + {compaction_workers} compaction"),
                );

                notes.push(
                    "Fjall 2.11.2 selected for MSRV compatibility with local rustc 1.89.0 (fjall 3.x requires rustc >= 1.90.0).".to_string(),
                );
                notes.push(
                    "With manual_journal_persist=false, every insert/remove flushes the 8 KiB journal BufWriter to OS Page Cache (write() syscall), matching RocksDB WAL durability but stronger than MarmotKV's userspace-buffered WAL.".to_string(),
                );
                notes.push(
                    "Shared block cache (quick_cache) caches both data and index blocks within the configured byte budget.".to_string(),
                );
                notes.push(
                    "Write backpressure active: slows/halts foreground writers on L0 run buildup (>=20 / >=32) or write buffer saturation.".to_string(),
                );
                (
                    ks_cfg,
                    p_opts,
                    sync_per_write,
                    "partially_comparable".to_string(),
                )
            }
        };

        let keyspace = ks_config.open()?;
        let partition = keyspace.open_partition("default", part_opts)?;

        let durability_on_put = if sync_per_write {
            "fsync_per_write (PersistMode::SyncAll after each put/delete)".to_string()
        } else {
            "os_page_cache (journal BufWriter flushed via PersistMode::Buffer on every put/delete)"
                .to_string()
        };

        params.insert(
            "transaction_semantics".into(),
            "non-transactional Keyspace (MVCC seqno per op)".into(),
        );
        params.insert("write_batch_size".into(), "1 (single-op API)".into());

        let effective = EffectiveEngineConfig {
            engine: EngineKind::Fjall.as_str().to_string(),
            engine_version: FJALL_VERSION.to_string(),
            profile_mode: format!("{:?}", config.engine_mode).to_lowercase(),
            comparability,
            durability_on_put,
            parameters: params,
            notes,
        };

        Ok(Self {
            keyspace,
            partition,
            sync_per_write,
            effective,
        })
    }

    fn snapshot_backlog(&self) -> BacklogSnapshot {
        let active_compactions = self.keyspace.active_compactions();
        let segments = self.partition.segment_count();
        let write_buf = self.keyspace.write_buffer_size();
        let disk_bytes = self.keyspace.disk_space();
        BacklogSnapshot {
            pending_memtables: None,
            l0_files: None,
            total_sst_files: Some(segments),
            active_compactions: Some(active_compactions),
            compaction_pending: Some(active_compactions > 0),
            disk_bytes: Some(disk_bytes),
            note: format!(
                "write_buf={}B, segments={}, journals={}, active_compactions={}, flushes_completed={}, compactions_completed={}",
                write_buf,
                segments,
                self.keyspace.journal_count(),
                active_compactions,
                self.keyspace.flushes_completed(),
                self.keyspace.compactions_completed()
            ),
        }
    }
}

impl KvEngine for FjallEngine {
    fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.partition.insert(key, value)?;
        if self.sync_per_write {
            self.keyspace.persist(PersistMode::SyncAll)?;
        }
        Ok(())
    }

    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.partition.get(key)?.map(|v| v.to_vec()))
    }

    fn delete(&self, key: &[u8]) -> Result<()> {
        self.partition.remove(key)?;
        if self.sync_per_write {
            self.keyspace.persist(PersistMode::SyncAll)?;
        }
        Ok(())
    }

    fn scan(&self, start_key: &[u8], limit: usize, visitor: ScanVisitor<'_>) -> Result<usize> {
        if limit == 0 {
            return Ok(0);
        }
        let mut count = 0usize;
        for item in self.partition.range(start_key..) {
            let (k, v) = item?;
            visitor(&k, &v)?;
            count += 1;
            if count >= limit {
                break;
            }
        }
        Ok(count)
    }

    fn sync(&self) -> Result<()> {
        self.keyspace.persist(PersistMode::SyncAll)?;
        Ok(())
    }

    fn close(self: Box<Self>) -> Result<()> {
        self.keyspace.persist(PersistMode::SyncAll)?;
        let Self {
            keyspace,
            partition,
            ..
        } = *self;
        drop(partition);
        drop(keyspace);
        Ok(())
    }

    fn diagnostics(&self) -> Option<&dyn EngineDiagnostics> {
        Some(self)
    }
}

impl EngineDiagnostics for FjallEngine {
    fn engine_kind(&self) -> EngineKind {
        EngineKind::Fjall
    }

    fn engine_version(&self) -> String {
        FJALL_VERSION.to_string()
    }

    fn effective_config(&self) -> EffectiveEngineConfig {
        self.effective.clone()
    }

    fn stabilize(&self, timeout: Duration) -> Result<StabilizationReport> {
        let start = Instant::now();
        self.partition.rotate_memtable_and_wait()?;
        self.keyspace.persist(PersistMode::SyncAll)?;

        let mut last_compactions_done = self.keyspace.compactions_completed();
        let mut quiet_ticks = 0usize;
        while start.elapsed() < timeout {
            let active = self.keyspace.active_compactions();
            let completed = self.keyspace.compactions_completed();
            if active == 0 && completed == last_compactions_done {
                quiet_ticks += 1;
                if quiet_ticks >= 3 {
                    let backlog = self.snapshot_backlog();
                    return Ok(StabilizationReport {
                        settled: true,
                        elapsed_ms: start.elapsed().as_millis() as u64,
                        backlog_after: backlog,
                        note: "memtable rotated/flushed and background compactions idle"
                            .to_string(),
                    });
                }
            } else {
                last_compactions_done = completed;
                quiet_ticks = 0;
            }
            std::thread::sleep(Duration::from_millis(50));
        }

        let backlog = self.snapshot_backlog();
        Ok(StabilizationReport {
            settled: false,
            elapsed_ms: start.elapsed().as_millis() as u64,
            backlog_after: backlog,
            note: "stabilization timeout reached while compactions remained active".to_string(),
        })
    }

    fn backlog_snapshot(&self) -> BacklogSnapshot {
        self.snapshot_backlog()
    }
}
