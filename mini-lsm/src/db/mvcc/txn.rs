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

use std::{
    collections::HashSet,
    ops::Bound,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};

use anyhow::{Result, bail};
use bytes::Bytes;
use mini_skiplist::LockFreeSkipList;
use ouroboros::self_referencing;
use parking_lot::Mutex;

use crate::{
    db::engine::{LsmStorageInner, WriteBatchRecord},
    db::lsm_iterator::{FusedIterator, LsmIterator},
    db::mem_table::{MapRange, map_bound, scan_range},
    db::mvcc::CommittedTxnData,
    iterators::{StorageIterator, two_merge_iterator::TwoMergeIterator},
};

pub struct Transaction {
    pub(crate) read_ts: u64,
    pub(crate) inner: Arc<LsmStorageInner>,
    pub(crate) local_storage: OnceLock<Arc<LockFreeSkipList<Bytes, Bytes>>>,
    pub(crate) committed: AtomicBool,
    pub(crate) has_empty_key: AtomicBool,
    /// Key hashes tracked as `(write_set, read_set)` when serializable validation is enabled.
    pub(crate) key_hashes: Option<Mutex<(HashSet<u32>, HashSet<u32>)>>,
}

impl Transaction {
    fn local_storage_mut(&self) -> &Arc<LockFreeSkipList<Bytes, Bytes>> {
        self.local_storage
            .get_or_init(|| Arc::new(LockFreeSkipList::new()))
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.ensure_not_committed();
        // Record the lookup before any early return, including reads that miss.
        if let Some(key_hashes) = &self.key_hashes {
            let mut key_hashes = key_hashes.lock();
            let (_, read_set) = &mut *key_hashes;
            read_set.insert(farmhash::hash32(key));
        }
        if let Some(local) = self.local_storage.get()
            && let Some(value) = local.get_by(|stored| stored.as_ref().cmp(key))
        {
            if value.is_empty() {
                return Ok(None);
            }
            return Ok(Some(value.clone()));
        }
        self.inner.get_with_ts(key, self.read_ts)
    }

    pub fn scan(self: &Arc<Self>, lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> Result<TxnIterator> {
        self.ensure_not_committed();
        let local_iter = match self.local_storage.get() {
            Some(local) => {
                let mut iter = TxnLocalIteratorBuilder {
                    map: Some(local.clone()),
                    iter_builder: |map| {
                        map.as_ref()
                            .and_then(|m| scan_range(m, map_bound(lower), map_bound(upper)))
                    },
                    item: (Bytes::new(), Bytes::new()),
                }
                .build();
                iter.next()?;
                iter
            }
            None => TxnLocalIteratorBuilder {
                map: None,
                iter_builder: |_| None,
                item: (Bytes::new(), Bytes::new()),
            }
            .build(),
        };

        TxnIterator::create(
            self.clone(),
            TwoMergeIterator::create(
                local_iter,
                self.inner.scan_with_ts(lower, upper, self.read_ts)?,
            )?,
        )
    }

    /// An empty key invalidates the transaction. Commit will reject all writes.
    pub fn put(&self, key: &[u8], value: &[u8]) {
        self.ensure_not_committed();
        if key.is_empty() {
            self.has_empty_key.store(true, Ordering::SeqCst);
            return;
        }
        self.local_storage_mut()
            .insert(Bytes::copy_from_slice(key), Bytes::copy_from_slice(value));
        if let Some(key_hashes) = &self.key_hashes {
            let mut key_hashes = key_hashes.lock();
            let (write_set, _) = &mut *key_hashes;
            write_set.insert(farmhash::hash32(key));
        }
    }

    /// Stage a tombstone. As with put, an empty key invalidates the transaction.
    pub fn delete(&self, key: &[u8]) {
        self.put(key, &[]);
    }

    pub fn commit(&self) -> Result<()> {
        self.committed
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .expect("cannot operate on committed transaction");
        if self.has_empty_key.load(Ordering::SeqCst) {
            bail!("key must not be empty");
        }

        // Keep validation, the physical write, and metadata publication in one commit phase.
        let _commit_guard = self.inner.mvcc().commit_lock.lock();
        let serializable = self.key_hashes.is_some();

        if let Some(key_hashes) = &self.key_hashes {
            let key_hashes = key_hashes.lock();
            let (write_set, read_set) = &*key_hashes;

            // Read-only transactions can always be serialized at their snapshot timestamp.
            if !write_set.is_empty() {
                let committed_txns = self.inner.mvcc().committed_txns.lock();
                // The upper bound is implicit: commit_lock prevents a transaction at or after
                // our expected commit timestamp from being published during validation.
                for (_, committed_txn) in committed_txns.range((self.read_ts + 1)..) {
                    if !read_set.is_disjoint(&committed_txn.key_hashes) {
                        bail!("serializable check failed");
                    }
                }
            }
        }

        let batch = self
            .local_storage
            .get()
            .map(|local| {
                local
                    .iter()
                    .map(|(key, value)| {
                        if value.is_empty() {
                            WriteBatchRecord::Del(key.clone())
                        } else {
                            WriteBatchRecord::Put(key.clone(), value.clone())
                        }
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();

        let commit_ts = self.inner.write_batch_inner(&batch)?;

        // Publish the write set only after the batch has been written at commit_ts.
        if serializable {
            let mut committed_txns = self.inner.mvcc().committed_txns.lock();
            let mut key_hashes = self.key_hashes.as_ref().unwrap().lock();
            let (write_set, _) = &mut *key_hashes;
            let old_txn = committed_txns.insert(
                commit_ts,
                CommittedTxnData {
                    // The transaction is terminal, so move the set instead of cloning it.
                    key_hashes: std::mem::take(write_set),
                    read_ts: self.read_ts,
                    commit_ts,
                },
            );
            assert!(old_txn.is_none());

            // Transactions older than the oldest active snapshot can no longer participate in
            // serializable validation, so discard their conflict metadata from the oldest end.
            let watermark = self.inner.mvcc().watermark();
            while let Some(entry) = committed_txns.first_entry() {
                if *entry.key() < watermark {
                    entry.remove();
                } else {
                    break;
                }
            }
        }

        Ok(())
    }

    fn ensure_not_committed(&self) {
        assert!(
            !self.committed.load(Ordering::SeqCst),
            "cannot operate on committed transaction"
        );
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        self.inner.mvcc().ts.lock().1.remove_reader(self.read_ts);
    }
}

#[self_referencing]
pub struct TxnLocalIterator {
    /// Stores a reference to the skipmap when the transaction has local writes.
    map: Option<Arc<LockFreeSkipList<Bytes, Bytes>>>,
    /// Stores a skipmap iterator that refers to the lifetime of `TxnLocalIterator` itself.
    #[borrows(map)]
    #[not_covariant]
    iter: MapRange<'this, Bytes>,
    /// Stores the current key-value pair.
    item: (Bytes, Bytes),
}

impl TxnLocalIterator {
    fn entry_to_item(entry: Option<(&Bytes, &Bytes)>) -> (Bytes, Bytes) {
        entry
            .map(|(key, value)| (key.clone(), value.clone()))
            .unwrap_or_else(|| (Bytes::new(), Bytes::new()))
    }
}

impl StorageIterator for TxnLocalIterator {
    type KeyType<'a> = &'a [u8];

    fn value(&self) -> &[u8] {
        self.borrow_item().1.as_ref()
    }

    fn key(&self) -> &[u8] {
        self.borrow_item().0.as_ref()
    }

    fn is_valid(&self) -> bool {
        !self.borrow_item().0.is_empty()
    }

    fn next(&mut self) -> Result<()> {
        let item =
            self.with_iter_mut(|iter| Self::entry_to_item(iter.as_mut().and_then(Iterator::next)));
        self.with_mut(|fields| *fields.item = item);
        Ok(())
    }
}

pub struct TxnIterator {
    txn: Arc<Transaction>,
    iter: TwoMergeIterator<TxnLocalIterator, FusedIterator<LsmIterator>>,
}

impl TxnIterator {
    pub fn create(
        txn: Arc<Transaction>,
        iter: TwoMergeIterator<TxnLocalIterator, FusedIterator<LsmIterator>>,
    ) -> Result<Self> {
        let mut iter = Self { txn, iter };
        iter.skip_deletes()?;
        // A newly created iterator is already positioned at its first visible item.
        if iter.is_valid() {
            iter.add_to_read_set(iter.key());
        }
        Ok(iter)
    }

    fn skip_deletes(&mut self) -> Result<()> {
        // Tombstones are not visible to the caller and must not enter the read set.
        while self.iter.is_valid() && self.iter.value().is_empty() {
            self.iter.next()?;
        }
        Ok(())
    }

    fn add_to_read_set(&self, key: &[u8]) {
        if let Some(key_hashes) = &self.txn.key_hashes {
            let mut key_hashes = key_hashes.lock();
            let (_, read_set) = &mut *key_hashes;
            read_set.insert(farmhash::hash32(key));
        }
    }
}

impl StorageIterator for TxnIterator {
    type KeyType<'a>
        = &'a [u8]
    where
        Self: 'a;

    fn value(&self) -> &[u8] {
        self.iter.value()
    }

    fn key(&self) -> Self::KeyType<'_> {
        self.iter.key()
    }

    fn is_valid(&self) -> bool {
        self.iter.is_valid()
    }

    fn next(&mut self) -> Result<()> {
        self.iter.next()?;
        self.skip_deletes()?;
        // Track the next user-visible item after all tombstones have been skipped.
        if self.is_valid() {
            self.add_to_read_set(self.key());
        }
        Ok(())
    }

    fn num_active_iterators(&self) -> usize {
        self.iter.num_active_iterators()
    }
}
