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

//! Point lookups and range scans over a consistent storage snapshot.

use std::ops::Bound;
use std::sync::Arc;

use anyhow::Result;
use bytes::Bytes;

use super::compaction::CompactionOptions;
use super::engine::{LsmStorageInner, LsmStorageState};
use super::lsm_iterator::{FusedIterator, LsmIterator};
use super::mem_table::{map_bound, map_key_bound_plus_ts};
use super::mvcc::txn::TxnIterator;
use crate::internal_key::{KeySlice, TS_RANGE_BEGIN};
use crate::iterators::{
    StorageIterator, merge_iterator::MergeIterator, two_merge_iterator::TwoMergeIterator,
};
use crate::table::{SsTableIterator, SstConcatIterator, block::BlockIterator};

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

impl LsmStorageState {
    // Keep the winning block alive and copy only the final value. A positioned
    // iterator with an empty value is a visible tombstone, not a miss.
    fn lookup_ssts(&self, target: KeySlice, tiered: bool) -> Result<Option<BlockIterator>> {
        let hash = farmhash::fingerprint32(target.key_ref());
        // Flush publishes the oldest immutable first and prepends it to L0.
        // Compaction consumes all L0 files in its snapshot, leaving newer flushes.
        for id in &self.l0_sstables {
            if let Some(hit) = self.sstables[id].lookup(target, hash)? {
                return Ok(Some(hit));
            }
        }

        let mut best: Option<BlockIterator> = None;
        for (_, ids) in &self.levels {
            // A sorted run is disjoint in internal key order. Adjacent files
            // may share a user key, so include the snapshot timestamp here.
            let index =
                ids.partition_point(|id| self.sstables[id].last_key().as_key_slice() < target);
            let Some(id) = ids.get(index) else { continue };
            let table = &self.sstables[id];
            if best
                .as_ref()
                .is_some_and(|hit| table.max_ts() <= hit.key().ts())
            {
                continue;
            }
            let Some(hit) = table.lookup(target, hash)? else {
                continue;
            };
            // Tiers preserve flush age. Dynamic leveled compaction may skip
            // levels, so compare visible versions across levels, including deletes.
            if tiered || hit.key().ts() == target.ts() {
                return Ok(Some(hit));
            }
            if best
                .as_ref()
                .is_none_or(|prev| hit.key().ts() > prev.key().ts())
            {
                best = Some(hit);
            }
        }
        Ok(best)
    }
}

/// One layout and its visibility boundary. The active MemTable may still
/// receive newer versions, but neither it nor the SSTs are pruned in place.
pub(crate) struct PointSnapshot {
    state: Arc<LsmStorageState>,
    read_ts: u64,
    tiered: bool,
}

impl PointSnapshot {
    pub(crate) fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let snapshot = &self.state;
        let read_ts = self.read_ts;
        // MemTables are strictly ordered newest-to-oldest, and within each
        // MemTable keys are sorted by `(user_key ASC, ts DESC)`. Return
        // immediately on the first visible entry without building iterators.
        if let Some(value) = snapshot.memtable.get_with_ts(key, read_ts) {
            return Ok((!value.is_empty()).then_some(value));
        }
        for memtable in &snapshot.imm_memtables {
            if let Some(value) = memtable.get_with_ts(key, read_ts) {
                return Ok((!value.is_empty()).then_some(value));
            }
        }

        if snapshot.sstables.is_empty() {
            return Ok(None);
        }
        let target = KeySlice::from_slice(key, read_ts);
        Ok(snapshot
            .lookup_ssts(target, self.tiered)?
            .filter(|hit| !hit.value().is_empty())
            .map(|hit| Bytes::copy_from_slice(hit.value())))
    }
}

impl LsmStorageInner {
    pub(crate) fn point_snapshot(&self, txn_ts: Option<u64>) -> PointSnapshot {
        // Hold the layout stable while sampling the published timestamp. A
        // newer layout could have GC'd the version at an earlier timestamp,
        // and an older layout could miss writes to a replacement MemTable.
        // Explicit transactions already pin their timestamp in the watermark.
        let state = self.state.read();
        let read_ts = txn_ts.unwrap_or_else(|| self.mvcc().latest_commit_ts());
        PointSnapshot {
            state: Arc::clone(&state),
            read_ts,
            tiered: matches!(
                self.options.compaction_options,
                CompactionOptions::Tiered(_)
            ),
        }
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let _operation_guard = self.begin_operation()?;
        self.point_snapshot(None).get(key)
    }

    pub(crate) fn get_with_ts(&self, key: &[u8], read_ts: u64) -> Result<Option<Bytes>> {
        let _operation_guard = self.begin_operation()?;
        self.point_snapshot(Some(read_ts)).get(key)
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
