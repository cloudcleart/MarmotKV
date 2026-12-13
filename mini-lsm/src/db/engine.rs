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

use std::collections::{BTreeSet, HashMap};
use std::fs::File;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use parking_lot::{Mutex, MutexGuard, RwLock, RwLockReadGuard};

use crate::db::compaction::{
    CompactionController, CompactionOptions, LeveledCompactionController, LeveledCompactionOptions,
    SimpleLeveledCompactionController, SimpleLeveledCompactionOptions, TieredCompactionController,
};
use crate::db::lsm_iterator::{FusedIterator, LsmIterator};
use crate::db::manifest::{Manifest, ManifestRecord};
use crate::db::mem_table::{MemTable, map_bound, map_key_bound_plus_ts};
use crate::db::mvcc::{
    LsmMvccInner,
    txn::{Transaction, TxnIterator},
};
use crate::internal_key::{KeySlice, TS_RANGE_BEGIN, TS_RANGE_END};
use crate::iterators::{
    StorageIterator, merge_iterator::MergeIterator, two_merge_iterator::TwoMergeIterator,
};
use crate::table::SstConcatIterator;
use crate::table::{BlockCache, FileObject, SsTable, SsTableBuilder, SsTableIterator};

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
    fn create(options: &LsmStorageOptions) -> Self {
        let levels = match &options.compaction_options {
            CompactionOptions::Leveled(LeveledCompactionOptions { max_levels, .. })
            | CompactionOptions::Simple(SimpleLeveledCompactionOptions { max_levels, .. }) => (1
                ..=*max_levels)
                .map(|level| (level, Vec::new()))
                .collect::<Vec<_>>(),
            CompactionOptions::Tiered(_) => Vec::new(),
            CompactionOptions::NoCompaction => vec![(1, Vec::new())],
        };
        Self {
            memtable: Arc::new(MemTable::create(0)),
            imm_memtables: Vec::new(),
            l0_sstables: Vec::new(),
            levels,
            sstables: Default::default(),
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

fn range_overlap(
    user_begin: Bound<&[u8]>,
    user_end: Bound<&[u8]>,
    table_begin: KeySlice,
    table_end: KeySlice,
) -> bool {
    match user_end {
        Bound::Excluded(key) if key <= table_begin.key_ref() => return false,
        Bound::Included(key) if key < table_begin.key_ref() => return false,
        _ => {}
    }
    match user_begin {
        Bound::Excluded(key) if key >= table_end.key_ref() => return false,
        Bound::Included(key) if key > table_end.key_ref() => return false,
        _ => {}
    }
    true
}

fn key_within(user_key: &[u8], table_begin: KeySlice, table_end: KeySlice) -> bool {
    table_begin.key_ref() <= user_key && user_key <= table_end.key_ref()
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
                if !self.inner.state.read().memtable.is_empty() {
                    self.inner
                        .force_freeze_memtable(&self.inner.state_lock.lock())?;
                }
                while !self.inner.state.read().imm_memtables.is_empty() {
                    self.inner.force_flush_next_imm_memtable()?;
                }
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
        let compaction_pending = match &self.inner.compaction_controller {
            CompactionController::NoCompaction => false,
            controller => controller.generate_compaction_task(&snapshot).is_some(),
        };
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

    /// Only call this in test cases due to race conditions
    pub fn force_flush(&self) -> Result<()> {
        let _operation_guard = self.inner.begin_operation()?;
        if !self.inner.state.read().memtable.is_empty() {
            self.inner
                .force_freeze_memtable(&self.inner.state_lock.lock())?;
        }
        if !self.inner.state.read().imm_memtables.is_empty() {
            self.inner.force_flush_next_imm_memtable()?;
        }
        Ok(())
    }

    /// Safely freeze the active memtable (if non-empty) and flush all immutable memtables.
    /// Safe to call concurrently with the background flush thread.
    pub fn flush_all(&self) -> Result<()> {
        let _operation_guard = self.inner.begin_operation()?;
        {
            let state_lock = self.inner.state_lock.lock();
            if !self.inner.state.read().memtable.is_empty() {
                self.inner.force_freeze_memtable(&state_lock)?;
            }
        }
        while self.inner.try_flush_next_imm_memtable()? {}
        Ok(())
    }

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

    fn max_ts_in_memtable(memtable: &MemTable) -> Result<u64> {
        let mut iter = memtable.scan(Bound::Unbounded, Bound::Unbounded);
        let mut max_ts = 0;
        while iter.is_valid() {
            max_ts = max_ts.max(iter.key().ts());
            iter.next()?;
        }
        Ok(max_ts)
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
        let mut state = LsmStorageState::create(&options);
        let block_cache_capacity_blocks = block_cache_capacity_blocks.max(1);
        let block_cache = Arc::new(BlockCache::new(block_cache_capacity_blocks));
        // SST ids start at 1; recovery bumps this past every id seen on disk.
        let mut next_sst_id = 1;
        let mut last_commit_ts = 0;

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

        // The manifest records every flush/compaction so the LSM state can be
        // rebuilt on restart.
        let manifest_path = path.join("MANIFEST");
        let manifest = if !manifest_path.exists() {
            if options.enable_wal {
                state.memtable = Arc::new(MemTable::create_with_wal(
                    state.memtable.id(),
                    Self::path_of_wal_static(path, state.memtable.id()),
                )?);
            }
            // Fresh database: start an empty manifest.
            let manifest = Manifest::create(&manifest_path).context("failed to create manifest")?;
            manifest.add_record_when_init(ManifestRecord::NewMemtable(state.memtable.id()))?;
            manifest
        } else {
            // Existing database: replay the manifest to rebuild the LSM state.
            let (manifest, records) = Manifest::recover(&manifest_path)?;
            let mut memtables = BTreeSet::new();
            for record in records {
                match record {
                    ManifestRecord::Flush(sst_id) => {
                        memtables.remove(&sst_id);
                        // A flushed memtable became an SST. It lands in L0 for
                        // leveled/simple/no-compaction, or as a new tier otherwise.
                        if compaction_controller.flush_to_l0() {
                            state.l0_sstables.insert(0, sst_id);
                        } else {
                            state.levels.insert(0, (sst_id, vec![sst_id]));
                        }
                        next_sst_id = next_sst_id.max(sst_id);
                    }
                    ManifestRecord::Compaction(task, output) => {
                        // Re-apply the compaction's effect on the level layout.
                        // `in_recovery = true`: the SSTs aren't open yet, so the
                        // controller must not look at their first keys here.
                        let (new_state, _) = compaction_controller
                            .apply_compaction_result(&state, &task, &output, true);
                        state = new_state;
                        next_sst_id =
                            next_sst_id.max(output.iter().max().copied().unwrap_or_default());
                    }
                    ManifestRecord::NewMemtable(id) => {
                        next_sst_id = next_sst_id.max(id);
                        memtables.insert(id);
                    }
                }
            }

            // Now that the id lists are rebuilt, open every referenced SST.
            for sst_id in state
                .l0_sstables
                .iter()
                .chain(state.levels.iter().flat_map(|(_, ids)| ids))
            {
                let sst_id = *sst_id;
                let sst = SsTable::open(
                    sst_id,
                    Some(block_cache.clone()),
                    FileObject::open(&Self::path_of_sst_static(path, sst_id))
                        .with_context(|| format!("failed to open SST {sst_id}"))?,
                )?;
                last_commit_ts = last_commit_ts.max(sst.max_ts());
                state.sstables.insert(sst_id, Arc::new(sst));
            }

            // The next memtable uses the id right after the largest recovered id.
            next_sst_id += 1;

            // Leveled compaction keeps each level sorted by first key, but during
            // replay we could not read first keys. With all SSTs now open, sort.
            if let CompactionController::Leveled(_) = &compaction_controller {
                for (_, ssts) in &mut state.levels {
                    ssts.sort_by(|x, y| {
                        state
                            .sstables
                            .get(x)
                            .unwrap()
                            .first_key()
                            .cmp(state.sstables.get(y).unwrap().first_key())
                    });
                }
            }

            if options.enable_wal {
                for id in memtables {
                    let memtable =
                        MemTable::recover_from_wal(id, Self::path_of_wal_static(path, id))?;
                    last_commit_ts = last_commit_ts.max(Self::max_ts_in_memtable(&memtable)?);
                    if !memtable.is_empty() {
                        state.imm_memtables.insert(0, Arc::new(memtable));
                    }
                }
                state.memtable = Arc::new(MemTable::create_with_wal(
                    next_sst_id,
                    Self::path_of_wal_static(path, next_sst_id),
                )?);
            } else {
                // Start a fresh, empty memtable for incoming writes.
                state.memtable = Arc::new(MemTable::create(next_sst_id));
            }
            manifest.add_record_when_init(ManifestRecord::NewMemtable(state.memtable.id()))?;
            next_sst_id += 1;
            manifest
        };

        let storage = Self {
            operation_gate: RwLock::new(()),
            lifecycle: AtomicU8::new(STORAGE_RUNNING),
            background_error: Mutex::new(None),
            state: Arc::new(RwLock::new(Arc::new(state))),
            state_lock: Mutex::new(()),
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

    pub fn sync(&self) -> Result<()> {
        let _operation_guard = self.begin_operation()?;
        self.sync_wal()
    }

    fn sync_wal(&self) -> Result<()> {
        self.state.read().memtable.sync_wal()
    }

    pub fn add_compaction_filter(&self, compaction_filter: CompactionFilter) {
        let mut compaction_filters = self.compaction_filters.lock();
        compaction_filters.push(compaction_filter);
    }

    /// Get a key from the storage.
    pub fn get(self: &Arc<Self>, key: &[u8]) -> Result<Option<Bytes>> {
        let txn = self.mvcc().new_txn(self.clone(), self.options.serializable);
        txn.get(key)
    }

    pub(crate) fn get_with_ts(&self, key: &[u8], read_ts: u64) -> Result<Option<Bytes>> {
        let _operation_guard = self.begin_operation()?;
        let snapshot = {
            let guard = self.state.read();
            Arc::clone(&guard)
        };

        let lower = Bound::Included(KeySlice::from_slice(key, TS_RANGE_BEGIN));
        let upper = Bound::Included(KeySlice::from_slice(key, TS_RANGE_END));
        let mut memtable_iters = Vec::with_capacity(snapshot.imm_memtables.len() + 1);
        memtable_iters.push(Box::new(snapshot.memtable.scan(lower, upper)));
        for memtable in &snapshot.imm_memtables {
            memtable_iters.push(Box::new(memtable.scan(lower, upper)));
        }
        let memtable_iter = MergeIterator::create(memtable_iters);

        // Point lookup only needs SSTs whose key range and bloom filter may
        // contain the target key.
        let keep_table = |table: &SsTable| {
            key_within(
                key,
                table.first_key().as_key_slice(),
                table.last_key().as_key_slice(),
            ) && table
                .bloom
                .as_ref()
                .is_none_or(|bloom| bloom.may_contain(farmhash::fingerprint32(key)))
        };

        let mut l0_iters = Vec::with_capacity(snapshot.l0_sstables.len());
        for table_id in &snapshot.l0_sstables {
            let table = snapshot.sstables[table_id].clone();
            if keep_table(&table) {
                l0_iters.push(Box::new(SsTableIterator::create_and_seek_to_key(
                    table,
                    KeySlice::from_slice(key, TS_RANGE_BEGIN),
                )?));
            }
        }

        let l0_iter = MergeIterator::create(l0_iters);

        // Each lower level is a sorted run, so read it with concat instead of
        // opening every SST as an independent merge input.
        let mut level_iters = Vec::with_capacity(snapshot.levels.len());
        for (_, level_sst_ids) in &snapshot.levels {
            let mut level_ssts = Vec::with_capacity(level_sst_ids.len());
            for table_id in level_sst_ids {
                let table = snapshot.sstables[table_id].clone();
                if keep_table(&table) {
                    level_ssts.push(table);
                }
            }
            level_iters.push(Box::new(SstConcatIterator::create_and_seek_to_key(
                level_ssts,
                KeySlice::from_slice(key, TS_RANGE_BEGIN),
            )?));
        }

        let iter = LsmIterator::new(
            TwoMergeIterator::create(
                TwoMergeIterator::create(memtable_iter, l0_iter)?,
                MergeIterator::create(level_iters),
            )?,
            Bound::Unbounded,
            read_ts,
        )?;
        if iter.is_valid() && iter.key() == key {
            return Ok(Some(Bytes::copy_from_slice(iter.value())));
        }
        Ok(None)
    }

    /// Writes a batch directly and returns its commit timestamp.
    ///
    /// Serializable callers must validate before entering this low-level path.
    pub fn write_batch_inner<T: AsRef<[u8]>>(&self, batch: &[WriteBatchRecord<T>]) -> Result<u64> {
        let _operation_guard = self.begin_operation()?;
        let _write_guard = self.mvcc().write_lock.lock();
        let ts = self.mvcc().latest_commit_ts() + 1;

        let mut data = Vec::with_capacity(batch.len());
        for record in batch {
            match record {
                WriteBatchRecord::Put(key, value) => {
                    data.push((KeySlice::from_slice(key.as_ref(), ts), value.as_ref()))
                }
                WriteBatchRecord::Del(key) => {
                    data.push((KeySlice::from_slice(key.as_ref(), ts), b"".as_slice()))
                }
            }
        }

        let size = {
            let guard = self.state.read();
            guard.memtable.put_batch(&data)?;
            guard.memtable.approximate_size()
        };

        self.try_freeze(size)?;
        self.mvcc().update_commit_ts(ts);
        Ok(ts)
    }

    pub fn write_batch<T: AsRef<[u8]>>(
        self: &Arc<Self>,
        batch: &[WriteBatchRecord<T>],
    ) -> Result<()> {
        if !self.options.serializable {
            self.write_batch_inner(batch)?;
        } else {
            // Route writes through Transaction::commit so their write set is published for
            // validation by concurrent transactions.
            let txn = self.mvcc().new_txn(self.clone(), self.options.serializable);
            for record in batch {
                match record {
                    WriteBatchRecord::Put(key, value) => {
                        txn.put(key.as_ref(), value.as_ref());
                    }
                    WriteBatchRecord::Del(key) => {
                        txn.delete(key.as_ref());
                    }
                }
            }
            txn.commit()?;
        }
        Ok(())
    }

    /// Put a key-value pair into the storage by writing into the current memtable.
    pub fn put(self: &Arc<Self>, key: &[u8], value: &[u8]) -> Result<()> {
        if !self.options.serializable {
            self.write_batch_inner(&[WriteBatchRecord::Put(key, value)])?;
        } else {
            let txn = self.mvcc().new_txn(self.clone(), self.options.serializable);
            txn.put(key, value);
            txn.commit()?;
        }
        Ok(())
    }

    /// Remove a key from the storage by writing an empty value.
    pub fn delete(self: &Arc<Self>, key: &[u8]) -> Result<()> {
        if !self.options.serializable {
            self.write_batch_inner(&[WriteBatchRecord::Del(key)])?;
        } else {
            let txn = self.mvcc().new_txn(self.clone(), self.options.serializable);
            txn.delete(key);
            txn.commit()?;
        }
        Ok(())
    }

    fn try_freeze(&self, estimated_size: usize) -> Result<()> {
        if estimated_size >= self.options.target_sst_size {
            // Serialize state changes, then check again in case another writer
            // already froze the full memtable while this thread was waiting.
            let state_lock = self.state_lock.lock();
            let guard = self.state.read();
            if guard.memtable.approximate_size() >= self.options.target_sst_size {
                // Drop the read lock before force_freeze_memtable takes the write lock.
                drop(guard);
                self.force_freeze_memtable(&state_lock)?;
            }
        }
        Ok(())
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

    /// Force freeze the current memtable to an immutable memtable
    pub fn force_freeze_memtable(&self, state_lock_observer: &MutexGuard<'_, ()>) -> Result<()> {
        let memtable_id = self.next_sst_id();
        let new_memtable = if self.options.enable_wal {
            Arc::new(MemTable::create_with_wal(
                memtable_id,
                self.path_of_wal(memtable_id),
            )?)
        } else {
            Arc::new(MemTable::create(memtable_id))
        };

        let mut guard = self.state.write();
        // Build a new state snapshot and atomically replace the current one.
        let mut snapshot = guard.as_ref().clone();
        let old_memtable = std::mem::replace(&mut snapshot.memtable, new_memtable);
        // Immutable memtables are stored from newest to oldest.
        snapshot.imm_memtables.insert(0, old_memtable.clone());
        *guard = Arc::new(snapshot);
        drop(guard);

        old_memtable.sync_wal()?;
        self.manifest.as_ref().unwrap().add_record(
            state_lock_observer,
            ManifestRecord::NewMemtable(memtable_id),
        )?;
        self.sync_dir()?;

        Ok(())
    }

    /// Force flush the earliest-created immutable memtable to disk
    pub fn force_flush_next_imm_memtable(&self) -> Result<()> {
        let flushed = self.try_flush_next_imm_memtable()?;
        assert!(flushed, "no immutable memtable to flush");
        Ok(())
    }

    /// Flush the earliest-created immutable memtable if one exists.
    /// Returns `Ok(true)` if a memtable was flushed, or `Ok(false)` if none remained.
    pub(crate) fn try_flush_next_imm_memtable(&self) -> Result<bool> {
        // Serialize flush/freeze state changes so two flushers cannot pick the
        // same immutable memtable or publish SSTs in the wrong order.
        let state_lock = self.state_lock.lock();

        // Immutable memtables are stored from newest to oldest, so the last one
        // is the earliest memtable and should be flushed first.
        let Some(memtable_to_flush) = ({
            let guard = self.state.read();
            guard.imm_memtables.last().cloned()
        }) else {
            return Ok(false);
        };

        // Building the SST can be expensive, so do it without holding the state
        // read/write lock. The state_lock above still protects the flush order.
        let sst_id = memtable_to_flush.id();
        let mut builder = SsTableBuilder::new(self.options.block_size);
        memtable_to_flush.flush(&mut builder)?;
        let sst = Arc::new(builder.build(
            sst_id,
            Some(self.block_cache.clone()),
            self.path_of_sst(sst_id),
        )?);

        // Publish the new state atomically: remove the flushed memtable, add the
        // generated SST to L0, and make the SST object visible to readers.
        let mut guard = self.state.write();
        let mut snapshot = guard.as_ref().clone();
        let flushed_memtable = snapshot
            .imm_memtables
            .pop()
            .expect("immutable memtable disappeared before flush finished");
        assert_eq!(flushed_memtable.id(), sst_id);
        if self.compaction_controller.flush_to_l0() {
            // Leveled / simple / no-compaction: the flush lands in L0.
            snapshot.l0_sstables.insert(0, sst_id);
        } else {
            // Tiered compaction has no L0; the flush becomes a brand new tier
            // at the front (newest) of the levels list.
            snapshot.levels.insert(0, (sst_id, vec![sst_id]));
        }
        let old_sst = snapshot.sstables.insert(sst_id, sst);
        assert!(old_sst.is_none());
        *guard = Arc::new(snapshot);
        // Release the state write lock before touching the disk again.
        drop(guard);

        if self.options.enable_wal {
            std::fs::remove_file(self.path_of_wal(sst_id))?;
        }

        // The SST file is already durable; make sure its directory entry is too,
        // then record the flush in the manifest and fsync the manifest.
        self.sync_dir()?;
        self.manifest
            .as_ref()
            .unwrap()
            .add_record(&state_lock, ManifestRecord::Flush(sst_id))?;

        Ok(true)
    }

    pub fn new_txn(self: &Arc<Self>) -> Result<Arc<Transaction>> {
        let _operation_guard = self.begin_operation()?;
        Ok(self.mvcc().new_txn(self.clone(), self.options.serializable))
    }

    /// Create an iterator over a range of keys.
    pub fn scan(self: &Arc<Self>, lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> Result<TxnIterator> {
        let txn = self.mvcc().new_txn(self.clone(), self.options.serializable);
        txn.scan(lower, upper)
    }

    pub(crate) fn scan_with_ts(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
        read_ts: u64,
    ) -> Result<FusedIterator<LsmIterator>> {
        let _operation_guard = self.begin_operation()?;
        // Hold a stable state snapshot for the lifetime of iterator construction,
        // but do not keep the global state lock while the scan is consumed.
        let snapshot = {
            let guard = self.state.read();
            Arc::clone(&guard)
        };

        // MergeIterator resolves duplicate keys by input order, so iterators must
        // be added from newest to oldest.
        let (internal_lower, internal_upper) = map_key_bound_plus_ts(lower, upper, read_ts);
        let mut iters = Vec::with_capacity(snapshot.imm_memtables.len() + 1);
        iters.push(Box::new(
            snapshot.memtable.scan(internal_lower, internal_upper),
        ));
        for memtable in &snapshot.imm_memtables {
            iters.push(Box::new(memtable.scan(internal_lower, internal_upper)));
        }

        let memtable_iter = MergeIterator::create(iters);

        let mut sst_iters = Vec::with_capacity(snapshot.l0_sstables.len());
        for table_id in &snapshot.l0_sstables {
            let table = snapshot.sstables[table_id].clone();
            if !range_overlap(
                lower,
                upper,
                table.first_key().as_key_slice(),
                table.last_key().as_key_slice(),
            ) {
                continue;
            }

            let iter = match lower {
                Bound::Included(key) => SsTableIterator::create_and_seek_to_key(
                    table,
                    KeySlice::from_slice(key, TS_RANGE_BEGIN),
                )?,
                Bound::Excluded(key) => {
                    let mut iter = SsTableIterator::create_and_seek_to_key(
                        table,
                        KeySlice::from_slice(key, TS_RANGE_BEGIN),
                    )?;
                    while iter.is_valid() && iter.key().key_ref() == key {
                        iter.next()?;
                    }
                    iter
                }
                Bound::Unbounded => SsTableIterator::create_and_seek_to_first(table)?,
            };
            sst_iters.push(Box::new(iter));
        }

        let l0_iter = MergeIterator::create(sst_iters);

        // Lower-level SSTs are sorted and non-overlapping within each level.
        // Build one concat iterator per level, then merge levels together.
        let mut level_iters = Vec::with_capacity(snapshot.levels.len());
        for (_, level_sst_ids) in &snapshot.levels {
            let mut level_ssts = Vec::with_capacity(level_sst_ids.len());
            for table_id in level_sst_ids {
                let table = snapshot.sstables[table_id].clone();
                if range_overlap(
                    lower,
                    upper,
                    table.first_key().as_key_slice(),
                    table.last_key().as_key_slice(),
                ) {
                    level_ssts.push(table);
                }
            }

            let level_iter = match lower {
                Bound::Included(key) => SstConcatIterator::create_and_seek_to_key(
                    level_ssts,
                    KeySlice::from_slice(key, TS_RANGE_BEGIN),
                )?,
                Bound::Excluded(key) => {
                    let mut iter = SstConcatIterator::create_and_seek_to_key(
                        level_ssts,
                        KeySlice::from_slice(key, TS_RANGE_BEGIN),
                    )?;
                    while iter.is_valid() && iter.key().key_ref() == key {
                        iter.next()?;
                    }
                    iter
                }
                Bound::Unbounded => SstConcatIterator::create_and_seek_to_first(level_ssts)?,
            };
            level_iters.push(Box::new(level_iter));
        }

        // Merge in age order: memtables first, then overlapping L0 files, then
        // older lower-level sorted runs.
        let l0_memtable_iter = TwoMergeIterator::create(memtable_iter, l0_iter)?;
        let iter = TwoMergeIterator::create(l0_memtable_iter, MergeIterator::create(level_iters))?;
        Ok(FusedIterator::new(LsmIterator::new(
            iter,
            map_bound(upper),
            read_ts,
        )?))
    }
}
