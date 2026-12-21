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

use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Result, ensure};
use bytes::Bytes;
use mini_skiplist::{LockFreeRangeIterator, LockFreeSkipList};
use ouroboros::self_referencing;

use crate::db::wal::Wal;
use crate::internal_key::{KeyBytes, KeySlice, TS_DEFAULT, TS_RANGE_BEGIN, TS_RANGE_END};
use crate::iterators::StorageIterator;
use crate::table::SsTableBuilder;

/// A mem-table whose arena lives until the last iterator releases its Arc.
/// map: the skipmap that stores the key-value pairs in memory.
/// wal: the optional WAL instance for durability.
/// id: the unique identifier for this mem-table, which can be used as the file name when flushing to SSTable.
/// approximate_size: an atomic variable to keep track of the approximate size of the mem-table, which can be used for flushing strategy.
pub struct MemTable {
    map: Arc<LockFreeSkipList<KeyBytes, Bytes>>,
    wal: Option<Wal>,
    id: usize,
    approximate_size: Arc<AtomicUsize>,
}

/// Create a bound of `Bytes` from a bound of `&[u8]`.
pub(crate) fn map_bound(bound: Bound<&[u8]>) -> Bound<Bytes> {
    match bound {
        Bound::Included(x) => Bound::Included(Bytes::copy_from_slice(x)),
        Bound::Excluded(x) => Bound::Excluded(Bytes::copy_from_slice(x)),
        Bound::Unbounded => Bound::Unbounded,
    }
}

/// Convert a borrowed internal-key bound into an owned bound for `LockFreeSkipList::scan`.
pub(crate) fn map_key_bound(bound: Bound<KeySlice>) -> Bound<KeyBytes> {
    match bound {
        Bound::Included(key) => Bound::Included(KeyBytes::from_bytes_with_ts(
            Bytes::copy_from_slice(key.key_ref()),
            key.ts(),
        )),
        Bound::Excluded(key) => Bound::Excluded(KeyBytes::from_bytes_with_ts(
            Bytes::copy_from_slice(key.key_ref()),
            key.ts(),
        )),
        Bound::Unbounded => Bound::Unbounded,
    }
}

/// Add timestamp bounds to a user-key range.
pub(crate) fn map_key_bound_plus_ts<'a>(
    lower: Bound<&'a [u8]>,
    upper: Bound<&'a [u8]>,
    ts: u64,
) -> (Bound<KeySlice<'a>>, Bound<KeySlice<'a>>) {
    let lower = match lower {
        Bound::Included(key) => Bound::Included(KeySlice::from_slice(key, ts)),
        Bound::Excluded(key) => Bound::Excluded(KeySlice::from_slice(key, TS_RANGE_END)),
        Bound::Unbounded => Bound::Unbounded,
    };
    let upper = match upper {
        Bound::Included(key) => Bound::Included(KeySlice::from_slice(key, TS_RANGE_END)),
        Bound::Excluded(key) => Bound::Excluded(KeySlice::from_slice(key, TS_RANGE_BEGIN)),
        Bound::Unbounded => Bound::Unbounded,
    };
    (lower, upper)
}

impl MemTable {
    /// Create a new mem-table.
    pub fn create(id: usize) -> Self {
        Self {
            map: Arc::new(LockFreeSkipList::new()),
            wal: None,
            id,
            approximate_size: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Create a new mem-table with WAL
    pub fn create_with_wal(id: usize, path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            map: Arc::new(LockFreeSkipList::new()),
            wal: Some(Wal::create(path)?),
            id,
            approximate_size: Arc::new(AtomicUsize::new(0)),
        })
    }

    /// Create a memtable from WAL
    pub fn recover_from_wal(id: usize, path: impl AsRef<Path>) -> Result<Self> {
        let map = Arc::new(LockFreeSkipList::new());
        let wal = Wal::recover(path, &map)?;
        let approximate_size = map
            .iter()
            .map(|(key, value)| key.raw_len() + value.len())
            .sum();
        Ok(Self {
            map,
            wal: Some(wal),
            id,
            approximate_size: Arc::new(AtomicUsize::new(approximate_size)),
        })
    }

    pub fn for_testing_put_slice(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.put(KeySlice::from_slice(key, TS_DEFAULT), value)
    }

    pub fn for_testing_get_slice(&self, key: &[u8]) -> Option<Bytes> {
        self.get(KeySlice::from_slice(key, TS_DEFAULT))
    }

    pub fn for_testing_scan_slice(
        &self,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
    ) -> MemTableIterator {
        self.scan(
            lower.map(|key| KeySlice::from_slice(key, TS_DEFAULT)),
            upper.map(|key| KeySlice::from_slice(key, TS_DEFAULT)),
        )
    }

    /// Get a value by key.
    pub fn get(&self, key: KeySlice) -> Option<Bytes> {
        self.map
            .get_by(|stored| stored.as_key_slice().cmp(&key))
            .cloned()
    }

    /// Return the newest visible value for `key` at `<= read_ts` without
    /// allocating range bounds or constructing an iterator.
    pub fn get_with_ts(&self, key: &[u8], read_ts: u64) -> Option<Bytes> {
        let target = KeySlice::from_slice(key, read_ts);
        let (found_key, value) = self
            .map
            .lower_bound_by(|stored| stored.as_key_slice().cmp(&target))?;
        (found_key.key_ref() == key).then(|| value.clone())
    }

    /// Put a key-value pair into the mem-table.
    ///
    /// In week 1, day 1, simply put the key-value pair into the skipmap.
    /// In week 2, day 6, also flush the data to WAL.
    /// In week 3, day 5, modify the function to use the batch API.
    pub fn put(&self, key: KeySlice, value: &[u8]) -> Result<()> {
        self.put_batch(&[(key, value)])
    }

    /// Reject the entire batch before publishing any entry. With a WAL,
    /// validation happens during encoding, before the batch is appended.
    pub fn put_batch(&self, data: &[(KeySlice, &[u8])]) -> Result<()> {
        ensure!(
            data.iter().all(|(key, _)| !key.is_empty()),
            "key must not be empty"
        );
        if let Some(ref wal) = self.wal {
            wal.put_batch(data.iter().copied())?;
        }
        self.insert_batch(data.iter().map(|(key, value)| {
            (
                key.to_key_vec().into_key_bytes(),
                Bytes::copy_from_slice(value),
            )
        }));
        Ok(())
    }

    /// The caller has validated the entire request before queueing it.
    pub(super) fn append_wal(&self, ts: u64, batch: &super::write_queue::Batch) -> Result<()> {
        if let Some(ref wal) = self.wal {
            wal.put_batch(
                batch
                    .iter()
                    .map(|(k, v)| (KeySlice::from_slice(k, ts), v.as_ref())),
            )?;
        }
        Ok(())
    }

    pub(super) fn install_batch(&self, ts: u64, batch: super::write_queue::Batch) {
        self.insert_batch(
            batch
                .into_iter()
                .map(|(k, v)| (KeyBytes::from_bytes_with_ts(k, ts), v)),
        );
    }

    fn insert_batch(&self, entries: impl Iterator<Item = (KeyBytes, Bytes)>) {
        let mut estimated_size = 0;
        for (key, value) in entries {
            estimated_size += key.raw_len() + value.len();
            self.map.insert(key, value);
        }
        self.approximate_size
            .fetch_add(estimated_size, Ordering::Relaxed);
    }

    pub fn sync_wal(&self) -> Result<()> {
        if let Some(ref wal) = self.wal {
            wal.sync()?;
        }
        Ok(())
    }

    /// Get an iterator over a range of keys.
    pub fn scan(&self, lower: Bound<KeySlice>, upper: Bound<KeySlice>) -> MemTableIterator {
        let (lower, upper) = (map_key_bound(lower), map_key_bound(upper));
        let mut iter = MemTableIteratorBuilder {
            map: self.map.clone(),
            iter_builder: |map| scan_range(map, lower, upper),
            item: (KeyBytes::new(), Bytes::new()),
        }
        .build();
        iter.next().expect("memtable iterator cannot fail");
        iter
    }

    /// Flush the mem-table to SSTable.
    pub fn flush(&self, builder: &mut SsTableBuilder) -> Result<()> {
        for (key, value) in self.map.iter() {
            builder.add(key.as_key_slice(), value.as_ref());
        }
        Ok(())
    }

    pub fn id(&self) -> usize {
        self.id
    }

    pub fn approximate_size(&self) -> usize {
        self.approximate_size.load(Ordering::Relaxed)
    }

    /// Only use this function when closing the database
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

pub(crate) type MapRange<'a, K> = Option<LockFreeRangeIterator<'a, K, Bytes, (Bound<K>, Bound<K>)>>;

/// MVCC timestamp expansion can invert equal user-key bounds. The engine
/// treats empty ranges as exhausted, while the skip list rejects inverted bounds.
pub(crate) fn scan_range<K: Ord>(
    map: &LockFreeSkipList<K, Bytes>,
    lower: Bound<K>,
    upper: Bound<K>,
) -> MapRange<'_, K> {
    use Bound::*;
    let nonempty = match (&lower, &upper) {
        (Unbounded, _) | (_, Unbounded) => true,
        (Included(a), Included(b)) => a <= b,
        (Included(a) | Excluded(a), Included(b) | Excluded(b)) => a < b,
    };
    nonempty.then(|| map.scan((lower, upper)))
}

/// The cursor borrows the map owned by this iterator.
#[self_referencing]
pub struct MemTableIterator {
    /// Stores a reference to the skipmap.
    map: Arc<LockFreeSkipList<KeyBytes, Bytes>>,
    /// Stores a skipmap iterator that refers to the lifetime of `MemTableIterator` itself.
    #[borrows(map)]
    #[not_covariant]
    iter: MapRange<'this, KeyBytes>,
    /// Stores the current key-value pair.
    item: (KeyBytes, Bytes),
}

impl MemTableIterator {
    fn entry_to_item(entry: Option<(&KeyBytes, &Bytes)>) -> (KeyBytes, Bytes) {
        entry
            .map(|(key, value)| (key.clone(), value.clone()))
            .unwrap_or_else(|| (KeyBytes::new(), Bytes::new()))
    }
}

impl StorageIterator for MemTableIterator {
    type KeyType<'a> = KeySlice<'a>;

    fn value(&self) -> &[u8] {
        self.borrow_item().1.as_ref()
    }

    fn key(&self) -> KeySlice<'_> {
        self.borrow_item().0.as_key_slice()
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
