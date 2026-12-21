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

//! WAL synchronization, memtable rotation, and foreground and background flushes.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use parking_lot::MutexGuard;

use crate::db::engine::LsmStorageInner;
use crate::db::manifest::ManifestRecord;
use crate::db::mem_table::MemTable;
use crate::table::SsTableBuilder;

impl LsmStorageInner {
    pub(super) fn try_freeze(&self, estimated_size: usize) -> Result<()> {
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

    pub fn sync(&self) -> Result<()> {
        let _operation_guard = self.begin_operation()?;
        self.sync_wal()
    }

    pub(in crate::db) fn sync_wal(&self) -> Result<()> {
        self.state.read().memtable.sync_wal()
    }

    fn freeze_if_nonempty(&self, state_lock: &MutexGuard<'_, ()>) -> Result<()> {
        if !self.state.read().memtable.is_empty() {
            self.force_freeze_memtable(state_lock)?;
        }
        Ok(())
    }

    fn freeze_for_flush(&self) -> Result<MutexGuard<'_, ()>> {
        let freeze = || {
            let state_lock = self.state_lock.lock();
            self.freeze_if_nonempty(&state_lock)?;
            Ok(state_lock)
        };
        if cfg!(feature = "parallel-write") && !self.options.serializable {
            self.mvcc().order.barrier(freeze)
        } else {
            freeze()
        }
    }

    pub(in crate::db) fn flush_one(&self) -> Result<()> {
        let state_lock = self.freeze_for_flush()?;
        self.try_flush_next_imm_memtable(&state_lock)?;
        Ok(())
    }

    pub(in crate::db) fn flush_all(&self) -> Result<()> {
        drop(self.freeze_for_flush()?);
        // Release the lock between tables so writers and compaction can progress.
        while self.try_flush_next_imm_memtable(&self.state_lock.lock())? {}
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

    /// Flush the earliest-created immutable memtable if one exists.
    /// Returns `Ok(true)` if a memtable was flushed, or `Ok(false)` if none remained.
    pub(crate) fn try_flush_next_imm_memtable(
        &self,
        state_lock: &MutexGuard<'_, ()>,
    ) -> Result<bool> {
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

        // Keep the immutable table and its WAL available until the new SST
        // and its manifest record are durable. Readers can use the old snapshot
        // throughout the I/O; state_lock prevents another layout change.
        self.sync_dir()?;
        self.manifest
            .as_ref()
            .unwrap()
            .add_record(state_lock, ManifestRecord::Flush(sst_id))?;

        let mut guard = self.state.write();
        let mut snapshot = guard.as_ref().clone();
        let flushed_memtable = snapshot
            .imm_memtables
            .pop()
            .expect("immutable memtable disappeared before flush finished");
        assert_eq!(flushed_memtable.id(), sst_id);
        snapshot.add_flushed_sst(sst_id, &self.compaction_controller);
        let old_sst = snapshot.sstables.insert(sst_id, sst);
        assert!(old_sst.is_none());
        *guard = Arc::new(snapshot);
        // Release the state write lock before touching the disk again.
        drop(guard);

        if self.options.enable_wal {
            std::fs::remove_file(self.path_of_wal(sst_id))?;
        }

        Ok(true)
    }

    pub(crate) fn trigger_flush(&self) -> Result<()> {
        // Check the limit under the same lock that protects selection and
        // publication. A foreground flush may already have reduced the backlog.
        let state_lock = self.state_lock.lock();
        if self.state.read().imm_memtables.len() >= self.options.num_memtable_limit {
            self.try_flush_next_imm_memtable(&state_lock)?;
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
