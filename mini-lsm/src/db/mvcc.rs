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

pub mod txn;
pub mod watermark;

use std::{
    collections::{BTreeMap, HashSet},
    sync::{Arc, OnceLock, atomic::AtomicBool},
};

use parking_lot::Mutex;

use self::{txn::Transaction, watermark::Watermark};
use crate::db::engine::LsmStorageInner;

pub(crate) struct CommittedTxnData {
    pub(crate) key_hashes: HashSet<u32>,
    #[allow(dead_code)]
    pub(crate) read_ts: u64,
    #[allow(dead_code)]
    pub(crate) commit_ts: u64,
}

pub(crate) struct LsmMvccInner {
    pub(super) order: super::write::WriteOrder,
    pub(super) writers: super::write::WriteQueue,
    pub(crate) commit_lock: Mutex<()>,
    pub(crate) ts: Arc<Mutex<(u64, Watermark)>>,
    pub(crate) committed_txns: Arc<Mutex<BTreeMap<u64, CommittedTxnData>>>,
}

/// Pins a single point read until it finishes, including on I/O errors.
pub(crate) struct ReadGuard<'a> {
    mvcc: &'a LsmMvccInner,
    read_ts: u64,
}

impl ReadGuard<'_> {
    pub(crate) fn read_ts(&self) -> u64 {
        self.read_ts
    }
}

impl Drop for ReadGuard<'_> {
    fn drop(&mut self) {
        self.mvcc.unregister_reader(self.read_ts);
    }
}

impl LsmMvccInner {
    pub fn new(initial_ts: u64) -> Self {
        Self {
            order: super::write::WriteOrder::new(initial_ts),
            writers: Default::default(),
            commit_lock: Mutex::new(()),
            ts: Arc::new(Mutex::new((initial_ts, Watermark::new()))),
            committed_txns: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    pub fn latest_commit_ts(&self) -> u64 {
        self.ts.lock().0
    }

    pub fn update_commit_ts(&self, ts: u64) {
        self.ts.lock().0 = ts;
    }

    /// All ts (strictly) below this ts can be garbage collected.
    pub fn watermark(&self) -> u64 {
        let ts = self.ts.lock();
        ts.1.watermark().unwrap_or(ts.0)
    }

    fn register_reader(&self) -> u64 {
        // GC must not advance the watermark between sampling and pinning the published ts.
        let mut ts = self.ts.lock();
        let read_ts = ts.0;
        ts.1.add_reader(read_ts);
        read_ts
    }

    fn unregister_reader(&self, read_ts: u64) {
        self.ts.lock().1.remove_reader(read_ts);
    }

    pub(crate) fn read_guard(&self) -> ReadGuard<'_> {
        ReadGuard {
            mvcc: self,
            read_ts: self.register_reader(),
        }
    }

    pub fn new_txn(&self, inner: Arc<LsmStorageInner>, serializable: bool) -> Arc<Transaction> {
        Arc::new(Transaction {
            read_ts: self.register_reader(),
            inner,
            local_storage: OnceLock::new(),
            committed: AtomicBool::new(false),
            has_empty_key: AtomicBool::new(false),
            key_hashes: serializable.then(|| Mutex::new((HashSet::new(), HashSet::new()))),
        })
    }
}
