// Copyright (c) 2022-2025 Alex Chi Z
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Public database handle, shared engine state, and worker lifecycle.

use std::collections::HashMap;
use std::fs::File;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};

use anyhow::{Result, anyhow, bail};
use bytes::Bytes;
use parking_lot::{Mutex, RwLock, RwLockReadGuard};

use super::compaction::{
    CompactionController, CompactionOptions, LeveledCompactionController,
    SimpleLeveledCompactionController, TieredCompactionController,
};
use super::manifest::Manifest;
use super::mem_table::MemTable;
use super::mvcc::{
    LsmMvccInner,
    txn::{Transaction, TxnIterator},
};
use super::recovery::{RecoveredState, recover_or_create};
use crate::table::{BlockCache, SsTable};

const STORAGE_RUNNING: u8 = 0;
const STORAGE_CLOSING: u8 = 1;
const STORAGE_CLOSED: u8 = 2;

/// Represents the state of the storage engine.
#[derive(Clone)]
pub struct LsmStorageState {
    /// The current memtable.
    pub memtable: Arc<MemTable>,
    /// Immutable memtables, from latest to earliest.
    pub imm_memtables: Vec<Arc<MemTable>>,
    /// L0 SSTs, from latest to earliest.
    pub l0_sstables: Vec<usize>,
    /// SsTables sorted by key range; L1 - L_max for leveled compaction, or tiers for tiered
    /// compaction.
    pub levels: Vec<(usize, Vec<usize>)>,
    /// SST objects.
    pub sstables: HashMap<usize, Arc<SsTable>>,
}

pub enum WriteBatchRecord<T: AsRef<[u8]>> {
    Put(T, T),
    Del(T),
}

impl LsmStorageState {
    /// Live flushes and manifest replay must place each SST in the same run.
    pub(super) fn add_flushed_sst(&mut self, sst_id: usize, controller: &CompactionController) {
        if controller.flush_to_l0() {
            self.l0_sstables.insert(0, sst_id);
        } else {
            // Tiered compaction creates a new run for each flush, newest first.
            self.levels.insert(0, (sst_id, vec![sst_id]));
        }
    }
}

#[derive(Debug, Clone)]
pub struct LsmStorageOptions {
    // Block size in bytes
    pub block_size: usize,
    // SST size in bytes, also the approximate memtable capacity limit
    pub target_sst_size: usize,
    // Maximum number of memtables in memory, flush to L0 when exceeding this limit
    pub num_memtable_limit: usize,
    pub compaction_options: CompactionOptions,
    pub enable_wal: bool,
    pub serializable: bool,
}

impl LsmStorageOptions {
    pub fn default_for_no_compaction_test() -> Self {
        Self {
            block_size: 4096,
            target_sst_size: 2 << 20,
            compaction_options: CompactionOptions::NoCompaction,
            enable_wal: false,
            num_memtable_limit: 50,
            serializable: false,
        }
    }

    pub fn default_for_auto_flush_test() -> Self {
        Self {
            block_size: 4096,
            target_sst_size: 2 << 20,
            compaction_options: CompactionOptions::NoCompaction,
            enable_wal: false,
            num_memtable_limit: 2,
            serializable: false,
        }
    }

    pub fn default_for_compaction_test(compaction_options: CompactionOptions) -> Self {
        Self {
            block_size: 4096,
            target_sst_size: 1 << 20, // 1MB
            compaction_options,
            enable_wal: false,
            num_memtable_limit: 2,
            serializable: false,
        }
    }
}

#[derive(Clone, Debug)]
pub enum CompactionFilter {
    Prefix(Bytes),
}

/// Read-only runtime statistics snapshot for observability and benchmark diagnostics.
#[derive(Debug, Clone)]
pub struct StorageStats {
    pub active_memtable_bytes: usize,
    pub imm_memtable_count: usize,
    pub l0_sst_count: usize,
    pub level_sst_counts: Vec<(usize, usize)>,
    pub total_sst_count: usize,
    pub total_sst_bytes: u64,
    pub block_cache_capacity_blocks: u64,
    pub compaction_pending: bool,
}

/// A thin wrapper for `LsmStorageInner` and the user interface for MiniLSM.
pub struct MiniLsm {
    pub(crate) inner: Arc<LsmStorageInner>,
    /// Notifies the L0 flush thread to stop working.
    flush_notifier: crossbeam_channel::Sender<()>,
    /// The handle for the flush thread.
    flush_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// Notifies the compaction thread to stop working.
    compaction_notifier: crossbeam_channel::Sender<()>,
    /// The handle for the compaction thread.
    compaction_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// Stores the final shutdown error so repeated `close` calls are deterministic.
    shutdown_error: Mutex<Option<String>>,
}

impl Drop for MiniLsm {
    fn drop(&mut self) {
        if self.inner.lifecycle.load(Ordering::Acquire) != STORAGE_CLOSED
            && let Err(error) = self.shutdown()
        {
            eprintln!("mini-lsm shutdown during drop failed: {error:#}");
        }
    }
}

impl MiniLsm {
    /// Gracefully shut down the engine: stop the background threads and, when
    /// WAL is disabled, persist every in-memory write before returning.
    pub fn close(&self) -> Result<()> {
        self.shutdown()
    }

    fn shutdown(&self) -> Result<()> {
        // The exclusive lifecycle guard waits for every in-flight foreground
        // operation and prevents any new operation from starting.
        let _lifecycle_guard = self.inner.operation_gate.write();

        if self.inner.lifecycle.load(Ordering::Acquire) == STORAGE_CLOSED {
            return self.shutdown_result();
        }
        if self.inner.lifecycle.load(Ordering::Acquire) == STORAGE_CLOSING {
            bail!("storage is already closing");
        }
        self.inner
            .lifecycle
            .store(STORAGE_CLOSING, Ordering::Release);

        // Signal both background threads before joining either one.
        self.compaction_notifier.send(()).ok();
        self.flush_notifier.send(()).ok();

        let mut errors = Vec::new();
        if let Some(compaction_thread) = self.compaction_thread.lock().take()
            && compaction_thread.join().is_err()
        {
            errors.push("compaction thread panicked".to_string());
        }
        if let Some(flush_thread) = self.flush_thread.lock().take()
            && flush_thread.join().is_err()
        {
            errors.push("flush thread panicked".to_string());
        }

        let persist_result = (|| -> Result<()> {
            // Without a WAL, memtables only live in memory, so they must be
            // flushed to SSTs before shutdown completes.
            if !self.inner.options.enable_wal {
                self.inner.flush_all()?;
            } else {
                self.inner.sync_wal()?;
                self.inner.sync_dir()?;
            }
            Ok(())
        })();
        if let Err(error) = persist_result {
            errors.push(format!(
                "failed to persist storage during shutdown: {error:#}"
            ));
        }

        if let Some(error) = self.inner.background_error.lock().clone() {
            errors.push(format!("background worker failed: {error}"));
        }

        self.inner
            .lifecycle
            .store(STORAGE_CLOSED, Ordering::Release);

        if errors.is_empty() {
            *self.shutdown_error.lock() = None;
        } else {
            *self.shutdown_error.lock() = Some(errors.join("; "));
        }
        self.shutdown_result()
    }

    fn shutdown_result(&self) -> Result<()> {
        if let Some(error) = self.shutdown_error.lock().clone() {
            Err(anyhow!(error))
        } else {
            Ok(())
        }
    }

    /// Start the storage engine by either loading an existing directory or creating a new one if the directory does
    /// not exist.
    pub fn open(path: impl AsRef<Path>, options: LsmStorageOptions) -> Result<Arc<Self>> {
        Self::open_with_block_cache_capacity(path, options, 1024)
    }

    /// Start the storage engine with an explicit block cache entry capacity (number of decoded blocks).
    pub fn open_with_block_cache_capacity(
        path: impl AsRef<Path>,
        options: LsmStorageOptions,
        block_cache_capacity_blocks: u64,
    ) -> Result<Arc<Self>> {
        let inner = Arc::new(LsmStorageInner::open_with_block_cache_capacity(
            path,
            options,
            block_cache_capacity_blocks,
        )?);
        let (tx1, rx) = crossbeam_channel::unbounded();
        let compaction_thread = inner.spawn_compaction_thread(rx)?;
        let (tx2, rx) = crossbeam_channel::unbounded();
        let flush_thread = inner.spawn_flush_thread(rx)?;
        Ok(Arc::new(Self {
            inner,
            flush_notifier: tx2,
            flush_thread: Mutex::new(flush_thread),
            compaction_notifier: tx1,
            compaction_thread: Mutex::new(compaction_thread),
            shutdown_error: Mutex::new(None),
        }))
    }

    /// Return a read-only snapshot of memtable, SSTable, and pending compaction state.
    pub fn storage_stats(&self) -> StorageStats {
        let snapshot = {
            let guard = self.inner.state.read();
            Arc::clone(&guard)
        };
        let level_sst_counts = snapshot
            .levels
            .iter()
            .map(|(level, ids)| (*level, ids.len()))
            .collect::<Vec<_>>();
        let total_sst_bytes = snapshot
            .sstables
            .values()
            .map(|sst| sst.table_size())
            .sum::<u64>();
        let compaction_pending = self
            .inner
            .compaction_controller
            .generate_compaction_task(&snapshot)
            .is_some();
        StorageStats {
            active_memtable_bytes: snapshot.memtable.approximate_size(),
            imm_memtable_count: snapshot.imm_memtables.len(),
            l0_sst_count: snapshot.l0_sstables.len(),
            level_sst_counts,
            total_sst_count: snapshot.sstables.len(),
            total_sst_bytes,
            block_cache_capacity_blocks: self.inner.block_cache_capacity_blocks,
            compaction_pending,
        }
    }

    pub fn new_txn(&self) -> Result<Arc<Transaction>> {
        self.inner.new_txn()
    }

    pub fn write_batch<T: AsRef<[u8]>>(&self, batch: &[WriteBatchRecord<T>]) -> Result<()> {
        self.inner.write_batch(batch)
    }

    pub fn add_compaction_filter(&self, compaction_filter: CompactionFilter) -> Result<()> {
        let _operation_guard = self.inner.begin_operation()?;
        self.inner.add_compaction_filter(compaction_filter);
        Ok(())
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key)
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.inner.put(key, value)
    }

    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.inner.delete(key)
    }

    pub fn sync(&self) -> Result<()> {
        self.inner.sync()
    }

    pub fn scan(&self, lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> Result<TxnIterator> {
        self.inner.scan(lower, upper)
    }

    /// Freeze a nonempty active memtable and flush at most one immutable memtable.
    pub fn force_flush(&self) -> Result<()> {
        let _operation_guard = self.inner.begin_operation()?;
        self.inner.flush_one()
    }

    /// Freeze the active memtable and drain the immutable queue.
    pub fn flush_all(&self) -> Result<()> {
        let _operation_guard = self.inner.begin_operation()?;
        self.inner.flush_all()
    }

    /// Merge all currently published SSTs into the bottom level or one tier.
    /// Call flush_all first to include writes still in memory.
    pub fn force_full_compaction(&self) -> Result<()> {
        let _operation_guard = self.inner.begin_operation()?;
        self.inner.force_full_compaction()
    }
}

/// The storage interface of the LSM tree.
pub(crate) struct LsmStorageInner {
    /// Shared by foreground operations and shutdown to prevent close/write races.
    operation_gate: RwLock<()>,
    lifecycle: AtomicU8,
    /// The first background failure is retained and surfaced to callers.
    pub(crate) background_error: Mutex<Option<String>>,
    pub(crate) state: Arc<RwLock<Arc<LsmStorageState>>>,
    pub(crate) state_lock: Mutex<()>,
    /// Serialize manual and background merges. Acquire before state_lock.
    pub(super) compaction_lock: Mutex<()>,
    path: PathBuf,
    pub(crate) block_cache: Arc<BlockCache>,
    pub(crate) block_cache_capacity_blocks: u64,
    next_sst_id: AtomicUsize,
    pub(crate) options: Arc<LsmStorageOptions>,
    pub(crate) compaction_controller: CompactionController,
    pub(crate) manifest: Option<Manifest>,
    pub(crate) mvcc: Option<LsmMvccInner>,
    pub(crate) compaction_filters: Arc<Mutex<Vec<CompactionFilter>>>,
}

impl LsmStorageInner {
    pub(crate) fn begin_operation(&self) -> Result<RwLockReadGuard<'_, ()>> {
        let guard = self.operation_gate.read();
        match self.lifecycle.load(Ordering::Acquire) {
            STORAGE_RUNNING => {}
            STORAGE_CLOSING => bail!("storage is closing"),
            STORAGE_CLOSED => bail!("storage is closed"),
            state => bail!("storage has an invalid lifecycle state: {state}"),
        }
        if let Some(error) = self.background_error.lock().clone() {
            bail!("storage background worker failed: {error}");
        }
        Ok(guard)
    }

    pub(crate) fn record_background_error(&self, worker: &str, error: &anyhow::Error) {
        let mut background_error = self.background_error.lock();
        if background_error.is_none() {
            *background_error = Some(format!("{worker}: {error:#}"));
        }
    }

    pub(crate) fn next_sst_id(&self) -> usize {
        self.next_sst_id
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn mvcc(&self) -> &LsmMvccInner {
        self.mvcc.as_ref().unwrap()
    }

    /// Start the storage engine by either loading an existing directory or creating a new one if the directory does
    /// not exist.
    #[allow(dead_code)]
    pub(crate) fn open(path: impl AsRef<Path>, options: LsmStorageOptions) -> Result<Self> {
        Self::open_with_block_cache_capacity(path, options, 1024)
    }

    pub(crate) fn open_with_block_cache_capacity(
        path: impl AsRef<Path>,
        options: LsmStorageOptions,
        block_cache_capacity_blocks: u64,
    ) -> Result<Self> {
        let path = path.as_ref();
        std::fs::create_dir_all(path)?;
        let block_cache_capacity_blocks = block_cache_capacity_blocks.max(1);
        #[cfg(feature = "quick-cache")]
        let capacity = usize::try_from(block_cache_capacity_blocks)?;
        #[cfg(not(feature = "quick-cache"))]
        let capacity = block_cache_capacity_blocks;
        let block_cache = Arc::new(BlockCache::new(capacity));

        let compaction_controller = match &options.compaction_options {
            CompactionOptions::Leveled(options) => {
                CompactionController::Leveled(LeveledCompactionController::new(options.clone()))
            }
            CompactionOptions::Tiered(options) => {
                CompactionController::Tiered(TieredCompactionController::new(options.clone()))
            }
            CompactionOptions::Simple(options) => CompactionController::Simple(
                SimpleLeveledCompactionController::new(options.clone()),
            ),
            CompactionOptions::NoCompaction => CompactionController::NoCompaction,
        };

        let RecoveredState {
            state,
            manifest,
            next_sst_id,
            last_commit_ts,
        } = recover_or_create(path, &options, &compaction_controller, &block_cache)?;

        let storage = Self {
            operation_gate: RwLock::new(()),
            lifecycle: AtomicU8::new(STORAGE_RUNNING),
            background_error: Mutex::new(None),
            state: Arc::new(RwLock::new(Arc::new(state))),
            state_lock: Mutex::new(()),
            compaction_lock: Mutex::new(()),
            path: path.to_path_buf(),
            block_cache,
            block_cache_capacity_blocks,
            next_sst_id: AtomicUsize::new(next_sst_id),
            compaction_controller,
            manifest: Some(manifest),
            options: options.into(),
            mvcc: Some(LsmMvccInner::new(last_commit_ts)),
            compaction_filters: Arc::new(Mutex::new(Vec::new())),
        };

        // Persist the directory entry for the manifest (and any new memtable).
        storage.sync_dir()?;

        Ok(storage)
    }

    pub fn add_compaction_filter(&self, compaction_filter: CompactionFilter) {
        let mut compaction_filters = self.compaction_filters.lock();
        compaction_filters.push(compaction_filter);
    }

    pub(crate) fn path_of_sst_static(path: impl AsRef<Path>, id: usize) -> PathBuf {
        path.as_ref().join(format!("{:05}.sst", id))
    }

    pub(crate) fn path_of_sst(&self, id: usize) -> PathBuf {
        Self::path_of_sst_static(&self.path, id)
    }

    pub(crate) fn path_of_wal_static(path: impl AsRef<Path>, id: usize) -> PathBuf {
        path.as_ref().join(format!("{:05}.wal", id))
    }

    pub(crate) fn path_of_wal(&self, id: usize) -> PathBuf {
        Self::path_of_wal_static(&self.path, id)
    }

    pub(super) fn sync_dir(&self) -> Result<()> {
        // fsync the directory itself so that newly created (or removed) SST and
        // manifest entries survive a power loss, not just the file contents.
        File::open(&self.path)?.sync_all()?;
        Ok(())
    }

    pub fn new_txn(self: &Arc<Self>) -> Result<Arc<Transaction>> {
        let _operation_guard = self.begin_operation()?;
        Ok(self.mvcc().new_txn(self.clone(), self.options.serializable))
    }
}
