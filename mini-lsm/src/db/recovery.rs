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

//! Rebuild the table layout, live memtables, and counters before starting workers.

use std::collections::BTreeSet;
use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};

use super::compaction::{
    CompactionController, CompactionOptions, LeveledCompactionOptions,
    SimpleLeveledCompactionOptions,
};
use super::engine::{LsmStorageInner, LsmStorageOptions, LsmStorageState};
use super::manifest::{Manifest, ManifestRecord};
use super::mem_table::MemTable;
use crate::iterators::StorageIterator;
use crate::table::{BlockCache, FileObject, SsTable};

pub(super) struct RecoveredState {
    pub(super) state: LsmStorageState,
    pub(super) manifest: Manifest,
    pub(super) next_sst_id: usize,
    pub(super) last_commit_ts: u64,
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

fn max_ts_in_memtable(memtable: &MemTable) -> Result<u64> {
    let mut iter = memtable.scan(Bound::Unbounded, Bound::Unbounded);
    let mut max_ts = 0;
    while iter.is_valid() {
        max_ts = max_ts.max(iter.key().ts());
        iter.next()?;
    }
    Ok(max_ts)
}

pub(super) fn recover_or_create(
    path: &Path,
    options: &LsmStorageOptions,
    compaction_controller: &CompactionController,
    block_cache: &Arc<BlockCache>,
) -> Result<RecoveredState> {
    let mut state = LsmStorageState::create(options);
    // The first memtable gets ID 0. Recovery advances past every ID on disk.
    let mut next_sst_id = 1;
    let mut last_commit_ts = 0;

    // The manifest records every flush/compaction so the LSM state can be
    // rebuilt on restart.
    let manifest_path = path.join("MANIFEST");
    let manifest = if !manifest_path.exists() {
        if options.enable_wal {
            state.memtable = Arc::new(MemTable::create_with_wal(
                state.memtable.id(),
                LsmStorageInner::path_of_wal_static(path, state.memtable.id()),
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
                    state.add_flushed_sst(sst_id, compaction_controller);
                    next_sst_id = next_sst_id.max(sst_id);
                }
                ManifestRecord::Compaction(task, output) => {
                    // Re-apply the compaction's effect on the level layout.
                    // `in_recovery = true`: the SSTs aren't open yet, so the
                    // controller must not look at their first keys here.
                    let (new_state, _) = compaction_controller
                        .apply_compaction_result(&state, &task, &output, true)?;
                    state = new_state;
                    next_sst_id = next_sst_id.max(output.iter().max().copied().unwrap_or_default());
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
                FileObject::open(&LsmStorageInner::path_of_sst_static(path, sst_id))
                    .with_context(|| format!("failed to open SST {sst_id}"))?,
            )?;
            last_commit_ts = last_commit_ts.max(sst.max_ts());
            state.sstables.insert(sst_id, Arc::new(sst));
        }

        // The next memtable uses the id right after the largest recovered id.
        next_sst_id += 1;

        // Leveled compaction keeps each level sorted by first key, but during
        // replay we could not read first keys. With all SSTs now open, sort.
        if let CompactionController::Leveled(_) = compaction_controller {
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
                    MemTable::recover_from_wal(id, LsmStorageInner::path_of_wal_static(path, id))?;
                last_commit_ts = last_commit_ts.max(max_ts_in_memtable(&memtable)?);
                if !memtable.is_empty() {
                    state.imm_memtables.insert(0, Arc::new(memtable));
                }
            }
            state.memtable = Arc::new(MemTable::create_with_wal(
                next_sst_id,
                LsmStorageInner::path_of_wal_static(path, next_sst_id),
            )?);
        } else {
            // Start a fresh, empty memtable for incoming writes.
            state.memtable = Arc::new(MemTable::create(next_sst_id));
        }
        manifest.add_record_when_init(ManifestRecord::NewMemtable(state.memtable.id()))?;
        next_sst_id += 1;
        manifest
    };

    Ok(RecoveredState {
        state,
        manifest,
        next_sst_id,
        last_commit_ts,
    })
}
