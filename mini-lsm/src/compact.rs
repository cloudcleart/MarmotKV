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

#![allow(unused_variables)] // TODO(you): remove this lint after implementing this mod
#![allow(dead_code)] // TODO(you): remove this lint after implementing this mod

mod leveled;
mod simple_leveled;
mod tiered;

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
pub use leveled::{LeveledCompactionController, LeveledCompactionOptions, LeveledCompactionTask};
use parking_lot::MutexGuard;
use serde::{Deserialize, Serialize};
pub use simple_leveled::{
    SimpleLeveledCompactionController, SimpleLeveledCompactionOptions, SimpleLeveledCompactionTask,
};
pub use tiered::{TieredCompactionController, TieredCompactionOptions, TieredCompactionTask};

use crate::iterators::StorageIterator;
use crate::iterators::concat_iterator::SstConcatIterator;
use crate::iterators::merge_iterator::MergeIterator;
use crate::iterators::two_merge_iterator::TwoMergeIterator;
use crate::key::KeySlice;
use crate::lsm_storage::{CompactionFilter, LsmStorageInner, LsmStorageState};
use crate::manifest::ManifestRecord;
use crate::table::{SsTable, SsTableBuilder, SsTableIterator};

#[derive(Debug, Serialize, Deserialize)]
pub enum CompactionTask {
    Leveled(LeveledCompactionTask),
    Tiered(TieredCompactionTask),
    Simple(SimpleLeveledCompactionTask),
    ForceFullCompaction {
        l0_sstables: Vec<usize>,
        l1_sstables: Vec<usize>,
    },
}

impl CompactionTask {
    fn compact_to_bottom_level(&self) -> bool {
        match self {
            CompactionTask::ForceFullCompaction { .. } => true,
            CompactionTask::Leveled(task) => task.is_lower_level_bottom_level,
            CompactionTask::Simple(task) => task.is_lower_level_bottom_level,
            CompactionTask::Tiered(task) => task.bottom_tier_included,
        }
    }
}

pub(crate) enum CompactionController {
    Leveled(LeveledCompactionController),
    Tiered(TieredCompactionController),
    Simple(SimpleLeveledCompactionController),
    NoCompaction,
}

impl CompactionController {
    pub fn generate_compaction_task(&self, snapshot: &LsmStorageState) -> Option<CompactionTask> {
        match self {
            CompactionController::Leveled(ctrl) => ctrl
                .generate_compaction_task(snapshot)
                .map(CompactionTask::Leveled),
            CompactionController::Simple(ctrl) => ctrl
                .generate_compaction_task(snapshot)
                .map(CompactionTask::Simple),
            CompactionController::Tiered(ctrl) => ctrl
                .generate_compaction_task(snapshot)
                .map(CompactionTask::Tiered),
            CompactionController::NoCompaction => unreachable!(),
        }
    }

    pub fn apply_compaction_result(
        &self,
        snapshot: &LsmStorageState,
        task: &CompactionTask,
        output: &[usize],
        in_recovery: bool,
    ) -> (LsmStorageState, Vec<usize>) {
        match (self, task) {
            (CompactionController::Leveled(ctrl), CompactionTask::Leveled(task)) => {
                ctrl.apply_compaction_result(snapshot, task, output, in_recovery)
            }
            (CompactionController::Simple(ctrl), CompactionTask::Simple(task)) => {
                ctrl.apply_compaction_result(snapshot, task, output)
            }
            (CompactionController::Tiered(ctrl), CompactionTask::Tiered(task)) => {
                ctrl.apply_compaction_result(snapshot, task, output)
            }
            _ => unreachable!(),
        }
    }
}

impl CompactionController {
    pub fn flush_to_l0(&self) -> bool {
        matches!(
            self,
            Self::Leveled(_) | Self::Simple(_) | Self::NoCompaction
        )
    }
}

#[derive(Debug, Clone)]
pub enum CompactionOptions {
    /// Leveled compaction with partial compaction + dynamic level support (= RocksDB's Leveled
    /// Compaction)
    Leveled(LeveledCompactionOptions),
    /// Tiered compaction (= RocksDB's universal compaction)
    Tiered(TieredCompactionOptions),
    /// Simple leveled compaction
    Simple(SimpleLeveledCompactionOptions),
    /// In no compaction mode (week 1), always flush to L0
    NoCompaction,
}

impl LsmStorageInner {
    /// Drives a merged iterator over the compaction inputs and writes the
    /// result out as one or more sorted, non-overlapping SSTs.
    ///
    /// All compaction variants converge here once their input iterator is
    /// built; only the iterator construction differs between them.
    fn compact_generate_sst_from_iter(
        &self,
        mut iter: impl for<'a> StorageIterator<KeyType<'a> = KeySlice<'a>>,
        compact_to_bottom_level: bool,
    ) -> Result<Vec<Arc<SsTable>>> {
        let mut builder: Option<SsTableBuilder> = None;
        let mut new_sstables = Vec::new();
        let watermark = self.mvcc().watermark();
        let mut last_key: Option<Vec<u8>> = None;
        // For each user key, retain at most its newest version at or below the
        // watermark. All older versions are no longer visible to any snapshot.
        let mut retained_version_below_watermark = false;
        // Use a stable filter snapshot for this compaction without holding the
        // mutex while scanning and writing all input entries.
        let compaction_filters = self.compaction_filters.lock().clone();

        'outer: while iter.is_valid() {
            let is_new_key = last_key.as_deref() != Some(iter.key().key_ref());
            if is_new_key {
                last_key = Some(iter.key().key_ref().to_vec());
                retained_version_below_watermark = false;
            }

            if iter.key().ts() <= watermark {
                if retained_version_below_watermark {
                    iter.next()?;
                    continue;
                }
                retained_version_below_watermark = true;

                // At the bottom level there cannot be an older value in a lower
                // level. If the newest version of a key is an expired tombstone,
                // the tombstone and every older version of that key can be dropped.
                if compact_to_bottom_level && is_new_key && iter.value().is_empty() {
                    iter.next()?;
                    continue;
                }

                // A filter replaces the normally retained watermark-boundary
                // version. Since the state above is already marked as retained,
                // subsequent older versions of this user key will also be GC'd.
                for filter in &compaction_filters {
                    match filter {
                        CompactionFilter::Prefix(prefix)
                            if iter.key().key_ref().starts_with(prefix.as_ref()) =>
                        {
                            iter.next()?;
                            continue 'outer;
                        }
                        _ => {}
                    }
                }
            }

            if builder.is_none() {
                builder = Some(SsTableBuilder::new(self.options.block_size));
            }

            if builder.as_ref().unwrap().estimated_size() >= self.options.target_sst_size
                && is_new_key
            {
                let sst_id = self.next_sst_id();
                let builder_to_build = builder.take().unwrap();
                let sst = Arc::new(builder_to_build.build(
                    sst_id,
                    Some(self.block_cache.clone()),
                    self.path_of_sst(sst_id),
                )?);
                new_sstables.push(sst);
                builder = Some(SsTableBuilder::new(self.options.block_size));
            }

            builder.as_mut().unwrap().add(iter.key(), iter.value());

            iter.next()?;
        }

        // Flush the final partially-filled builder.
        if let Some(builder) = builder {
            let sst_id = self.next_sst_id();
            let sst = Arc::new(builder.build(
                sst_id,
                Some(self.block_cache.clone()),
                self.path_of_sst(sst_id),
            )?);
            new_sstables.push(sst);
        }

        Ok(new_sstables)
    }

    /// Loads the given SST ids from the snapshot into owned `Arc<SsTable>` handles.
    fn collect_ssts(snapshot: &LsmStorageState, sst_ids: &[usize]) -> Vec<Arc<SsTable>> {
        sst_ids
            .iter()
            .map(|sst_id| snapshot.sstables.get(sst_id).unwrap().clone())
            .collect()
    }

    fn compact(&self, task: &CompactionTask) -> Result<Vec<Arc<SsTable>>> {
        // Build output SSTs from a stable snapshot, but do not hold the
        // storage state lock while doing the actual merge and file writes.
        let snapshot = {
            let state = self.state.read();
            state.clone()
        };

        match task {
            CompactionTask::ForceFullCompaction {
                l0_sstables,
                l1_sstables,
            } => {
                // L0 files can overlap, so they still need a merge iterator. The
                // L1 files form one sorted, non-overlapping run, so concat reads
                // them sequentially and keeps only one SST iterator active.
                let mut l0_iters = Vec::with_capacity(l0_sstables.len());
                for sst_id in l0_sstables {
                    let table = snapshot.sstables.get(sst_id).unwrap().clone();
                    l0_iters.push(Box::new(SsTableIterator::create_and_seek_to_first(table)?));
                }
                let l1_ssts = Self::collect_ssts(&snapshot, l1_sstables);

                // L0 is newer than L1, and TwoMergeIterator prefers the first
                // iterator on duplicate keys, so newer L0 entries shadow L1.
                let iter = TwoMergeIterator::create(
                    MergeIterator::create(l0_iters),
                    SstConcatIterator::create_and_seek_to_first(l1_ssts)?,
                )?;
                self.compact_generate_sst_from_iter(iter, task.compact_to_bottom_level())
            }
            CompactionTask::Simple(simple_task) => {
                if let Some(_upper_level) = simple_task.upper_level {
                    // Li -> L(i+1): both levels are sorted, non-overlapping runs,
                    // so each becomes a single concat iterator (fewest active SST
                    // iterators). Upper is newer, so it goes first.
                    let upper_ssts =
                        Self::collect_ssts(&snapshot, &simple_task.upper_level_sst_ids);
                    let lower_ssts =
                        Self::collect_ssts(&snapshot, &simple_task.lower_level_sst_ids);
                    let iter = TwoMergeIterator::create(
                        SstConcatIterator::create_and_seek_to_first(upper_ssts)?,
                        SstConcatIterator::create_and_seek_to_first(lower_ssts)?,
                    )?;
                    self.compact_generate_sst_from_iter(iter, task.compact_to_bottom_level())
                } else {
                    // L0 -> L1: L0 SSTs overlap, so each needs its own iterator
                    // under a merge iterator; L1 is one concat run.
                    let mut l0_iters = Vec::with_capacity(simple_task.upper_level_sst_ids.len());
                    for sst_id in &simple_task.upper_level_sst_ids {
                        let table = snapshot.sstables.get(sst_id).unwrap().clone();
                        l0_iters.push(Box::new(SsTableIterator::create_and_seek_to_first(table)?));
                    }
                    let l1_ssts = Self::collect_ssts(&snapshot, &simple_task.lower_level_sst_ids);
                    let iter = TwoMergeIterator::create(
                        MergeIterator::create(l0_iters),
                        SstConcatIterator::create_and_seek_to_first(l1_ssts)?,
                    )?;
                    self.compact_generate_sst_from_iter(iter, task.compact_to_bottom_level())
                }
            }
            CompactionTask::Tiered(tiered_task) => {
                // Each tier is a single sorted, non-overlapping run, so it
                // becomes one concat iterator. Tiers are listed newest-first, so
                // feeding them to the merge iterator in order lets newer entries
                // shadow older ones.
                let mut tier_iters = Vec::with_capacity(tiered_task.tiers.len());
                for (_tier_id, sst_ids) in &tiered_task.tiers {
                    let ssts = Self::collect_ssts(&snapshot, sst_ids);
                    tier_iters.push(Box::new(SstConcatIterator::create_and_seek_to_first(ssts)?));
                }
                let iter = MergeIterator::create(tier_iters);
                self.compact_generate_sst_from_iter(iter, task.compact_to_bottom_level())
            }
            CompactionTask::Leveled(leveled_task) => {
                if leveled_task.upper_level.is_some() {
                    // Li -> L(i+1): both levels are sorted, non-overlapping runs, so each
                    // becomes a single concat iterator. Upper is newer, so it goes first.
                    let upper_ssts =
                        Self::collect_ssts(&snapshot, &leveled_task.upper_level_sst_ids);
                    let lower_ssts =
                        Self::collect_ssts(&snapshot, &leveled_task.lower_level_sst_ids);
                    let iter = TwoMergeIterator::create(
                        SstConcatIterator::create_and_seek_to_first(upper_ssts)?,
                        SstConcatIterator::create_and_seek_to_first(lower_ssts)?,
                    )?;
                    self.compact_generate_sst_from_iter(iter, task.compact_to_bottom_level())
                } else {
                    // L0 -> base level: L0 SSTs overlap, so each needs its own iterator
                    // under a merge iterator; the lower level is one concat run.
                    let mut l0_iters = Vec::with_capacity(leveled_task.upper_level_sst_ids.len());
                    for sst_id in &leveled_task.upper_level_sst_ids {
                        let table = snapshot.sstables.get(sst_id).unwrap().clone();
                        l0_iters.push(Box::new(SsTableIterator::create_and_seek_to_first(table)?));
                    }
                    let lower_ssts =
                        Self::collect_ssts(&snapshot, &leveled_task.lower_level_sst_ids);
                    let iter = TwoMergeIterator::create(
                        MergeIterator::create(l0_iters),
                        SstConcatIterator::create_and_seek_to_first(lower_ssts)?,
                    )?;
                    self.compact_generate_sst_from_iter(iter, task.compact_to_bottom_level())
                }
            }
        }
    }

    /// Durably record a finished compaction. The new SST files must already be
    /// on disk; this fsyncs their directory entries before appending the
    /// `Compaction` record so the manifest never references a missing file.
    fn record_compaction(
        &self,
        state_lock: &MutexGuard<()>,
        task: CompactionTask,
        output: Vec<usize>,
    ) -> Result<()> {
        self.sync_dir()?;
        self.manifest
            .as_ref()
            .unwrap()
            .add_record(state_lock, ManifestRecord::Compaction(task, output))?;
        Ok(())
    }

    pub fn force_full_compaction(&self) -> Result<()> {
        // Capture the exact SST ids that participate in this compaction. New
        // L0 files may appear before the result is published.
        let snapshot = {
            let state = self.state.read();
            state.clone()
        };
        let l0_sstables = snapshot.l0_sstables.clone();
        let l1_sstables = snapshot.levels[0].1.clone();
        let task = CompactionTask::ForceFullCompaction {
            l0_sstables: l0_sstables.clone(),
            l1_sstables: l1_sstables.clone(),
        };

        let new_sstables = self.compact(&task)?;
        let mut new_sst_ids = Vec::with_capacity(new_sstables.len());

        {
            // Publish the new L1 run as one atomic state replacement. The new
            // SST files already exist on disk before readers can observe them.
            let state_lock = self.state_lock.lock();
            let mut state = self.state.read().as_ref().clone();

            for old_sst_id in l0_sstables.iter().chain(l1_sstables.iter()) {
                let old_sst = state.sstables.remove(old_sst_id);
                assert!(old_sst.is_some());
            }

            for new_sst in new_sstables {
                new_sst_ids.push(new_sst.sst_id());
                let old_sst = state.sstables.insert(new_sst.sst_id(), new_sst);
                assert!(old_sst.is_none());
            }

            let mut compacted_l0_sstables = l0_sstables.iter().copied().collect::<HashSet<_>>();
            // Remove only the L0 files compacted by this task, keeping any
            // newer flushes that arrived while compaction was running.
            state.l0_sstables = state
                .l0_sstables
                .iter()
                .filter(|sst_id| !compacted_l0_sstables.remove(sst_id))
                .copied()
                .collect();
            assert!(compacted_l0_sstables.is_empty());

            assert_eq!(state.levels.len(), 1);
            // Task 1 only has one lower level. The old L1 run must still be
            // exactly the one we compacted; otherwise another compaction raced.
            assert_eq!(state.levels[0].1, l1_sstables);
            state.levels[0].1 = new_sst_ids.clone();

            *self.state.write() = Arc::new(state);

            self.record_compaction(&state_lock, task, new_sst_ids)?;
        }

        // Readers hold Arc<SsTable> objects from the old snapshot, so physical
        // files can be unlinked after the new state is published.
        for old_sst_id in l0_sstables.iter().chain(l1_sstables.iter()) {
            std::fs::remove_file(self.path_of_sst(*old_sst_id))?;
        }

        Ok(())
    }

    fn trigger_compaction(&self) -> Result<()> {
        // Ask the controller whether anything needs compacting right now.
        let snapshot = {
            let state = self.state.read();
            state.clone()
        };
        let Some(task) = self
            .compaction_controller
            .generate_compaction_task(&snapshot)
        else {
            // Nothing to do this tick.
            return Ok(());
        };

        // Run the actual merge without holding the state lock; this produces a
        // fresh set of SSTs but does not yet publish them.
        let new_sstables = self.compact(&task)?;
        let output = new_sstables
            .iter()
            .map(|sst| sst.sst_id())
            .collect::<Vec<_>>();

        let ssts_to_remove = {
            // Re-read the latest state under the lock: an L0 flush may have
            // landed while we were compacting, so we must not clobber it.
            let state_lock = self.state_lock.lock();
            let mut snapshot = self.state.read().as_ref().clone();

            // Register the freshly built SSTs in the table map.
            let mut new_sst_ids = Vec::with_capacity(new_sstables.len());
            for new_sst in new_sstables {
                new_sst_ids.push(new_sst.sst_id());
                let old = snapshot.sstables.insert(new_sst.sst_id(), new_sst);
                assert!(old.is_none());
            }

            // Let the controller compute the new level layout and tell us which
            // old SST ids are now dead.
            let (mut new_state, files_to_remove) = self
                .compaction_controller
                .apply_compaction_result(&snapshot, &task, &output, false);

            // Drop the dead SSTs from the table map and keep their handles so we
            // can delete the files after the new state is published.
            let mut ssts_to_remove = Vec::with_capacity(files_to_remove.len());
            for file_id in &files_to_remove {
                let sst = new_state.sstables.remove(file_id).unwrap();
                ssts_to_remove.push(sst);
            }

            // Publish the new state atomically.
            *self.state.write() = Arc::new(new_state);

            self.record_compaction(&state_lock, task, output)?;

            ssts_to_remove
        };

        // Readers still holding old snapshots own their own Arc<SsTable>, so the
        // physical files can now be unlinked safely.
        for sst in ssts_to_remove {
            std::fs::remove_file(self.path_of_sst(sst.sst_id()))?;
        }

        Ok(())
    }

    pub(crate) fn spawn_compaction_thread(
        self: &Arc<Self>,
        rx: crossbeam_channel::Receiver<()>,
    ) -> Result<Option<std::thread::JoinHandle<()>>> {
        if let CompactionOptions::Leveled(_)
        | CompactionOptions::Simple(_)
        | CompactionOptions::Tiered(_) = self.options.compaction_options
        {
            let this = self.clone();
            let handle = std::thread::spawn(move || {
                let ticker = crossbeam_channel::tick(Duration::from_millis(50));
                loop {
                    crossbeam_channel::select! {
                        recv(ticker) -> _ => if let Err(e) = this.trigger_compaction() {
                            this.record_background_error("compaction", &e);
                            eprintln!("compaction failed: {e:#}");
                            return;
                        },
                        recv(rx) -> _ => return
                    }
                }
            });
            return Ok(Some(handle));
        }
        Ok(None)
    }

    fn trigger_flush(&self) -> Result<()> {
        let should_flush = {
            let state = self.state.read();
            !state.imm_memtables.is_empty()
                && state.imm_memtables.len() + 1 > self.options.num_memtable_limit
        };

        if should_flush {
            self.force_flush_next_imm_memtable()?;
        }

        Ok(())
    }

    pub(crate) fn spawn_flush_thread(
        self: &Arc<Self>,
        rx: crossbeam_channel::Receiver<()>,
    ) -> Result<Option<std::thread::JoinHandle<()>>> {
        let this = self.clone();
        let handle = std::thread::spawn(move || {
            let ticker = crossbeam_channel::tick(Duration::from_millis(50));
            loop {
                crossbeam_channel::select! {
                    recv(ticker) -> _ => if let Err(e) = this.trigger_flush() {
                        this.record_background_error("flush", &e);
                        eprintln!("flush failed: {e:#}");
                        return;
                    },
                    recv(rx) -> _ => return
                }
            }
        });
        Ok(Some(handle))
    }
}
