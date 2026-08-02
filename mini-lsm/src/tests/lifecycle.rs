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
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use bytes::Bytes;
use tempfile::tempdir;

use crate::lsm_storage::{CompactionFilter, LsmStorageOptions, MiniLsm};

#[test]
fn test_close_is_terminal_and_idempotent() {
    let dir = tempdir().unwrap();
    let options = LsmStorageOptions::default_for_no_compaction_test();
    let storage = MiniLsm::open(&dir, options.clone()).unwrap();
    storage.put(b"persisted", b"value").unwrap();

    let pending_txn = storage.new_txn().unwrap();
    pending_txn.put(b"late-transaction", b"value");

    storage.close().unwrap();
    storage.close().unwrap();

    assert!(storage.get(b"persisted").is_err());
    assert!(storage.put(b"late-put", b"value").is_err());
    assert!(storage.delete(b"persisted").is_err());
    assert!(storage.sync().is_err());
    assert!(storage.new_txn().is_err());
    assert!(storage.scan(Bound::Unbounded, Bound::Unbounded).is_err());
    assert!(storage.force_flush().is_err());
    assert!(storage.force_full_compaction().is_err());
    assert!(
        storage
            .add_compaction_filter(CompactionFilter::Prefix(Bytes::from_static(b"prefix")))
            .is_err()
    );
    assert!(pending_txn.commit().is_err());

    drop(pending_txn);
    drop(storage);

    let reopened = MiniLsm::open(&dir, options).unwrap();
    assert_eq!(
        reopened.get(b"persisted").unwrap().as_deref(),
        Some(b"value".as_slice())
    );
    assert_eq!(reopened.get(b"late-put").unwrap(), None);
    assert_eq!(reopened.get(b"late-transaction").unwrap(), None);
    reopened.close().unwrap();
}

#[test]
fn test_drop_persists_memtable_without_wal() {
    let dir = tempdir().unwrap();
    let options = LsmStorageOptions::default_for_no_compaction_test();

    {
        let storage = MiniLsm::open(&dir, options.clone()).unwrap();
        storage.put(b"key", b"value").unwrap();
        // No explicit close: Drop must stop workers and flush the memtable.
    }

    let reopened = MiniLsm::open(&dir, options).unwrap();
    assert_eq!(
        reopened.get(b"key").unwrap().as_deref(),
        Some(b"value".as_slice())
    );
    reopened.close().unwrap();
}

#[test]
fn test_close_waits_for_in_flight_writes() {
    let dir = tempdir().unwrap();
    let options = LsmStorageOptions::default_for_no_compaction_test();
    let storage = MiniLsm::open(&dir, options.clone()).unwrap();
    let successful_writes = Arc::new(AtomicUsize::new(0));
    let close_requested = Arc::new(AtomicBool::new(false));
    let (first_write_tx, first_write_rx) = crossbeam_channel::bounded(1);

    let writer_storage = storage.clone();
    let writer_successful_writes = successful_writes.clone();
    let writer_close_requested = close_requested.clone();
    let writer = std::thread::spawn(move || {
        writer_storage.put(b"key-000", b"value").unwrap();
        writer_successful_writes.fetch_add(1, Ordering::Release);
        first_write_tx.send(()).unwrap();

        while !writer_close_requested.load(Ordering::Acquire) {
            std::thread::yield_now();
        }
        if writer_storage.put(b"key-001", b"value").is_ok() {
            writer_successful_writes.fetch_add(1, Ordering::Release);
        }
    });

    first_write_rx.recv().unwrap();
    close_requested.store(true, Ordering::Release);
    storage.close().unwrap();
    writer.join().unwrap();

    let successful_writes = successful_writes.load(Ordering::Acquire);
    assert!((1..=2).contains(&successful_writes));
    drop(storage);

    let reopened = MiniLsm::open(&dir, options).unwrap();
    for index in 0..successful_writes {
        let key = format!("key-{index:03}");
        assert_eq!(
            reopened.get(key.as_bytes()).unwrap().as_deref(),
            Some(b"value".as_slice())
        );
    }
    reopened.close().unwrap();
}
