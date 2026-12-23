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

use super::engine::LsmStorageInner;
use super::lsm_iterator::{FusedIterator, LsmIterator};
use super::mem_table::{map_bound, map_key_bound_plus_ts};
use super::mvcc::txn::TxnIterator;
use crate::internal_key::{KeySlice, TS_RANGE_BEGIN};
use crate::iterators::{
    StorageIterator, merge_iterator::MergeIterator, two_merge_iterator::TwoMergeIterator,
};
use crate::table::{SsTable, SsTableIterator, SstConcatIterator};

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

impl LsmStorageInner {
    /// Get a key from the storage.
    pub fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        // A standalone read never commits, so even serializable mode needs no read set.
        let guard = self.mvcc().read_guard();
        self.get_with_ts(key, guard.read_ts())
    }

    pub(crate) fn get_with_ts(&self, key: &[u8], read_ts: u64) -> Result<Option<Bytes>> {
        let _operation_guard = self.begin_operation()?;
        let snapshot = {
            let guard = self.state.read();
            Arc::clone(&guard)
        };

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
            if !level_ssts.is_empty() {
                level_iters.push(Box::new(SstConcatIterator::create_and_seek_to_key(
                    level_ssts,
                    KeySlice::from_slice(key, TS_RANGE_BEGIN),
                )?));
            }
        }

        if l0_iters.is_empty() && level_iters.is_empty() {
            return Ok(None);
        }

        let iter = LsmIterator::new(
            TwoMergeIterator::create(
                TwoMergeIterator::create(
                    MergeIterator::create(Vec::new()),
                    MergeIterator::create(l0_iters),
                )?,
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
