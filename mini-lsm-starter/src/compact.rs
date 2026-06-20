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
use serde::{Deserialize, Serialize};
pub use simple_leveled::{
    SimpleLeveledCompactionController, SimpleLeveledCompactionOptions, SimpleLeveledCompactionTask,
};
pub use tiered::{TieredCompactionController, TieredCompactionOptions, TieredCompactionTask};

use crate::iterators::StorageIterator;
use crate::iterators::concat_iterator::SstConcatIterator;
use crate::iterators::merge_iterator::MergeIterator;
use crate::iterators::two_merge_iterator::TwoMergeIterator;
use crate::lsm_storage::{LsmStorageInner, LsmStorageState};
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
    fn compact(&self, task: &CompactionTask) -> Result<Vec<Arc<SsTable>>> {
        // Build output SSTs from a stable snapshot, but do not hold the
        // storage state lock while doing the actual merge and file writes.
        let snapshot = {
            let state = self.state.read();
            state.clone()
        };

        let CompactionTask::ForceFullCompaction {
            l0_sstables,
            l1_sstables,
        } = task
        else {
            unimplemented!("automatic compaction is implemented in later tasks")
        };

        // L0 files can overlap, so they still need a merge iterator. The L1
        // files form one sorted, non-overlapping run, so concat reads them
        // sequentially and keeps only one SST iterator active.
        let mut l0_iters = Vec::with_capacity(l0_sstables.len());
        for sst_id in l0_sstables {
            let table = snapshot.sstables.get(sst_id).unwrap().clone();
            l0_iters.push(Box::new(SsTableIterator::create_and_seek_to_first(table)?));
        }
        let mut l1_ssts = Vec::with_capacity(l1_sstables.len());
        for sst_id in l1_sstables {
            l1_ssts.push(snapshot.sstables.get(sst_id).unwrap().clone());
        }

        // L0 is newer than L1, and TwoMergeIterator prefers the first iterator
        // on duplicate keys, so newer L0 entries shadow older L1 entries.
        let mut iter = TwoMergeIterator::create(
            MergeIterator::create(l0_iters),
            SstConcatIterator::create_and_seek_to_first(l1_ssts)?,
        )?;
        let mut builder = None;
        let mut new_sstables = Vec::new();

        while iter.is_valid() {
            // Full compaction reaches the bottom level for this task, so the
            // newest tombstone can be dropped instead of being written out.
            if !iter.value().is_empty() {
                let builder_inner =
                    builder.get_or_insert_with(|| SsTableBuilder::new(self.options.block_size));
                builder_inner.add(iter.key(), iter.value());

                // Split the sorted output run into multiple SSTs when it grows
                // past the configured target size.
                if builder_inner.estimated_size() >= self.options.target_sst_size {
                    let sst_id = self.next_sst_id();
                    let builder_to_build = builder.take().unwrap();
                    let sst = Arc::new(builder_to_build.build(
                        sst_id,
                        Some(self.block_cache.clone()),
                        self.path_of_sst(sst_id),
                    )?);
                    new_sstables.push(sst);
                }
            }
            iter.next()?;
        }

        // Flush the final partially-filled builder. If every surviving key was
        // a tombstone, builder stays None and compaction produces no new SST.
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
            let _state_lock = self.state_lock.lock();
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
            state.levels[0].1 = new_sst_ids;

            *self.state.write() = Arc::new(state);
        }

        // Readers hold Arc<SsTable> objects from the old snapshot, so physical
        // files can be unlinked after the new state is published.
        for old_sst_id in l0_sstables.iter().chain(l1_sstables.iter()) {
            std::fs::remove_file(self.path_of_sst(*old_sst_id))?;
        }

        Ok(())
    }

    fn trigger_compaction(&self) -> Result<()> {
        unimplemented!()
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
                            eprintln!("compaction failed: {}", e);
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
                        eprintln!("flush failed: {}", e);
                    },
                    recv(rx) -> _ => return
                }
            }
        });
        Ok(Some(handle))
    }
}
