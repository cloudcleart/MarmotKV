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

//! Write entry points, batch preparation, and direct commits.

use std::sync::Arc;

use anyhow::{Result, ensure};
use bytes::Bytes;

use crate::db::engine::{LsmStorageInner, WriteBatchRecord};
use crate::db::wal::Wal;

// Keep the common one-record request inline, including when ownership changes.
pub(in crate::db) type Batch = smallvec::SmallVec<[(Bytes, Bytes); 1]>;

impl LsmStorageInner {
    /// Writes a batch and returns its commit timestamp.
    ///
    /// Serializable callers must validate before entering this low-level path.
    pub fn write_batch_inner<T: AsRef<[u8]>>(&self, batch: &[WriteBatchRecord<T>]) -> Result<u64> {
        let _operation_guard = self.begin_operation()?;
        // Copy once on the calling thread. Queued requests must not borrow the
        // caller's stack, and user AsRef code runs before taking write_lock.
        let mut data = Batch::with_capacity(batch.len());
        let mut wal_len = 0;
        for record in batch {
            let (key, value) = match record {
                WriteBatchRecord::Put(k, v) => (k.as_ref(), v.as_ref()),
                WriteBatchRecord::Del(k) => (k.as_ref(), &[][..]),
            };
            ensure!(!key.is_empty(), "key must not be empty");
            if self.options.enable_wal {
                wal_len = Wal::checked_len(wal_len, key, value)?;
            }
            data.push((Bytes::copy_from_slice(key), Bytes::copy_from_slice(value)));
        }

        let mvcc = self.mvcc();
        if cfg!(feature = "parallel-write") && !self.options.serializable {
            return mvcc.order.submit(
                |ts| {
                    let table = self.state.read().memtable.clone();
                    table.append_wal(ts, &data)?;
                    Ok(move || {
                        table.install_batch(ts, data);
                        table.approximate_size() >= self.options.target_sst_size
                    })
                },
                || self.force_freeze_memtable(&self.state_lock.lock()),
                |ts| mvcc.update_commit_ts(ts),
            );
        }
        mvcc.writers.submit(data, &mvcc.order.write_lock, |batch| {
            self.commit_batch(batch)
        })
    }

    fn commit_batch(&self, batch: Batch) -> Result<u64> {
        let ts = self.mvcc().latest_commit_ts() + 1;
        let size = {
            let guard = self.state.read();
            guard.memtable.append_wal(ts, &batch)?;
            guard.memtable.install_batch(ts, batch);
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
}
