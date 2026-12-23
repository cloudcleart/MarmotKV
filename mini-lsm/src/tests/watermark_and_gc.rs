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

use bytes::Bytes;
use tempfile::tempdir;

use crate::{
    db::compaction::CompactionOptions,
    db::engine::{LsmStorageOptions, MiniLsm, WriteBatchRecord},
    db::mvcc::watermark::Watermark,
    internal_key::KeySlice,
};

use super::harness::{check_iter_result_by_key, construct_merge_iterator_over_storage};

#[test]
fn test_watermark_tracks_oldest_reader() {
    let mut watermark = Watermark::new();
    watermark.add_reader(0);
    for i in 1..=1000 {
        watermark.add_reader(i);
        assert_eq!(watermark.watermark(), Some(0));
        assert_eq!(watermark.num_retained_snapshots(), i as usize + 1);
    }
    let mut cnt = 1001;
    for i in 0..500 {
        watermark.remove_reader(i);
        assert_eq!(watermark.watermark(), Some(i + 1));
        cnt -= 1;
        assert_eq!(watermark.num_retained_snapshots(), cnt);
    }
    for i in (501..=1000).rev() {
        watermark.remove_reader(i);
        assert_eq!(watermark.watermark(), Some(500));
        cnt -= 1;
        assert_eq!(watermark.num_retained_snapshots(), cnt);
    }
    watermark.remove_reader(500);
    assert_eq!(watermark.watermark(), None);
    assert_eq!(watermark.num_retained_snapshots(), 0);
    watermark.add_reader(2000);
    watermark.add_reader(2000);
    watermark.add_reader(2001);
    assert_eq!(watermark.num_retained_snapshots(), 2);
    assert_eq!(watermark.watermark(), Some(2000));
    watermark.remove_reader(2000);
    assert_eq!(watermark.num_retained_snapshots(), 2);
    assert_eq!(watermark.watermark(), Some(2000));
    watermark.remove_reader(2000);
    assert_eq!(watermark.num_retained_snapshots(), 1);
    assert_eq!(watermark.watermark(), Some(2001));
}

#[test]
fn test_snapshot_lifecycle_updates_watermark() {
    let dir = tempdir().unwrap();
    let options = LsmStorageOptions::default_for_compaction_test(CompactionOptions::NoCompaction);
    let storage = MiniLsm::open(&dir, options.clone()).unwrap();
    let txn1 = storage.new_txn().unwrap();
    let txn2 = storage.new_txn().unwrap();
    storage.put(b"233", b"23333").unwrap();
    let txn3 = storage.new_txn().unwrap();
    assert_eq!(storage.inner.mvcc().watermark(), txn1.read_ts);
    drop(txn1);
    assert_eq!(storage.inner.mvcc().watermark(), txn2.read_ts);
    drop(txn2);
    assert_eq!(storage.inner.mvcc().watermark(), txn3.read_ts);
    drop(txn3);
    assert_eq!(
        storage.inner.mvcc().watermark(),
        storage.inner.mvcc().latest_commit_ts()
    );
}

#[test]
fn test_compaction_gc_respects_watermark() {
    let dir = tempdir().unwrap();
    let options = LsmStorageOptions::default_for_compaction_test(CompactionOptions::NoCompaction);
    let storage = MiniLsm::open(&dir, options.clone()).unwrap();
    let snapshot0 = storage.new_txn().unwrap();
    storage
        .write_batch(&[
            WriteBatchRecord::Put(b"a", b"1"),
            WriteBatchRecord::Put(b"b", b"1"),
        ])
        .unwrap();
    let snapshot1 = storage.new_txn().unwrap();
    storage
        .write_batch(&[
            WriteBatchRecord::Put(b"a", b"2"),
            WriteBatchRecord::Put(b"d", b"2"),
        ])
        .unwrap();
    let snapshot2 = storage.new_txn().unwrap();
    storage
        .write_batch(&[
            WriteBatchRecord::Put(b"a", b"3"),
            WriteBatchRecord::Del(b"d"),
        ])
        .unwrap();
    let snapshot3 = storage.new_txn().unwrap();
    storage
        .write_batch(&[
            WriteBatchRecord::Put(b"c", b"4"),
            WriteBatchRecord::Del(b"a"),
        ])
        .unwrap();

    storage.force_flush().unwrap();
    storage.force_full_compaction().unwrap();

    let mut iter = construct_merge_iterator_over_storage(&storage.inner.state.read());
    check_iter_result_by_key(
        &mut iter,
        vec![
            (Bytes::from("a"), Bytes::new()),
            (Bytes::from("a"), Bytes::from("3")),
            (Bytes::from("a"), Bytes::from("2")),
            (Bytes::from("a"), Bytes::from("1")),
            (Bytes::from("b"), Bytes::from("1")),
            (Bytes::from("c"), Bytes::from("4")),
            (Bytes::from("d"), Bytes::new()),
            (Bytes::from("d"), Bytes::from("2")),
        ],
    );

    drop(snapshot0);
    storage.force_full_compaction().unwrap();

    let mut iter = construct_merge_iterator_over_storage(&storage.inner.state.read());
    check_iter_result_by_key(
        &mut iter,
        vec![
            (Bytes::from("a"), Bytes::new()),
            (Bytes::from("a"), Bytes::from("3")),
            (Bytes::from("a"), Bytes::from("2")),
            (Bytes::from("a"), Bytes::from("1")),
            (Bytes::from("b"), Bytes::from("1")),
            (Bytes::from("c"), Bytes::from("4")),
            (Bytes::from("d"), Bytes::new()),
            (Bytes::from("d"), Bytes::from("2")),
        ],
    );

    drop(snapshot1);
    storage.force_full_compaction().unwrap();

    let mut iter = construct_merge_iterator_over_storage(&storage.inner.state.read());
    check_iter_result_by_key(
        &mut iter,
        vec![
            (Bytes::from("a"), Bytes::new()),
            (Bytes::from("a"), Bytes::from("3")),
            (Bytes::from("a"), Bytes::from("2")),
            (Bytes::from("b"), Bytes::from("1")),
            (Bytes::from("c"), Bytes::from("4")),
            (Bytes::from("d"), Bytes::new()),
            (Bytes::from("d"), Bytes::from("2")),
        ],
    );

    drop(snapshot2);
    storage.force_full_compaction().unwrap();

    let mut iter = construct_merge_iterator_over_storage(&storage.inner.state.read());
    check_iter_result_by_key(
        &mut iter,
        vec![
            (Bytes::from("a"), Bytes::new()),
            (Bytes::from("a"), Bytes::from("3")),
            (Bytes::from("b"), Bytes::from("1")),
            (Bytes::from("c"), Bytes::from("4")),
        ],
    );

    drop(snapshot3);
    storage.force_full_compaction().unwrap();

    let mut iter = construct_merge_iterator_over_storage(&storage.inner.state.read());
    check_iter_result_by_key(
        &mut iter,
        vec![
            (Bytes::from("b"), Bytes::from("1")),
            (Bytes::from("c"), Bytes::from("4")),
        ],
    );
}

#[test]
fn standalone_get_ignores_installed_but_unpublished_versions() {
    let dir = tempdir().unwrap();
    let options = LsmStorageOptions::default_for_compaction_test(CompactionOptions::NoCompaction);
    let db = MiniLsm::open(&dir, options).unwrap();
    db.put(b"k", b"old").unwrap();
    let mvcc = db.inner.mvcc();
    let next = mvcc.latest_commit_ts() + 1;
    // Model the gap between batch installation and ordered publication.
    db.inner
        .state
        .read()
        .memtable
        .put_batch(&[
            (KeySlice::from_slice(b"k", next), b""),
            (KeySlice::from_slice(b"added", next), b"new"),
        ])
        .unwrap();
    assert_eq!(db.get(b"k").unwrap(), Some(Bytes::from_static(b"old")));
    assert_eq!(db.get(b"added").unwrap(), None);
    mvcc.update_commit_ts(next);
    assert_eq!(db.get(b"k").unwrap(), None);
    assert_eq!(db.get(b"added").unwrap(), Some(Bytes::from_static(b"new")));
}

#[test]
fn point_snapshot_survives_flush_and_gc_without_pinning_watermark() {
    let dir = tempdir().unwrap();
    let options = LsmStorageOptions::default_for_compaction_test(CompactionOptions::NoCompaction);
    let db = MiniLsm::open(&dir, options).unwrap();
    db.put(b"sst", b"old").unwrap();
    db.put(b"deleted", b"old").unwrap();
    db.force_flush().unwrap();
    let path = db.inner.path_of_sst(db.inner.state.read().l0_sstables[0]);
    assert!(path.exists());
    db.put(b"mem", b"old").unwrap();
    db.delete(b"deleted").unwrap();

    // Pause the lookup after snapshot capture. Advance both the timestamp
    // and the layout on another thread before reading any of the old blocks.
    let snapshot = db.inner.point_snapshot(None);
    let mvcc = db.inner.mvcc();
    assert_eq!(mvcc.ts.lock().1.watermark(), None);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            db.put(b"mem", b"new").unwrap();
            db.put(b"deleted", b"new").unwrap();
            db.delete(b"sst").unwrap();
            db.force_flush().unwrap();
            db.put(b"late", b"new").unwrap();
            db.force_flush().unwrap();
            db.force_full_compaction().unwrap();
        });
    });

    assert!(!path.exists());
    assert_eq!(mvcc.watermark(), mvcc.latest_commit_ts());
    let old = Some(Bytes::from_static(b"old"));
    let new = Some(Bytes::from_static(b"new"));
    assert_eq!(snapshot.get(b"sst").unwrap(), old);
    assert_eq!(snapshot.get(b"mem").unwrap(), old);
    assert_eq!(snapshot.get(b"deleted").unwrap(), None);
    assert_eq!(snapshot.get(b"late").unwrap(), None);
    assert_eq!(db.get(b"sst").unwrap(), None);
    for key in [b"mem".as_slice(), b"deleted", b"late"] {
        assert_eq!(db.get(key).unwrap(), new);
    }
}

#[test]
fn standalone_reads_preserve_transaction_watermark() {
    for serializable in [false, true] {
        let dir = tempdir().unwrap();
        let mut options =
            LsmStorageOptions::default_for_compaction_test(CompactionOptions::NoCompaction);
        options.serializable = serializable;
        let db = MiniLsm::open(&dir, options).unwrap();
        let mvcc = db.inner.mvcc();
        db.put(b"k", b"v").unwrap();
        let txn = db.new_txn().unwrap();
        assert_eq!(db.get(b"k").unwrap(), Some(Bytes::from_static(b"v")));
        assert_eq!(db.get(b"missing").unwrap(), None);
        db.delete(b"k").unwrap();
        assert_eq!(db.get(b"k").unwrap(), None);
        assert_eq!(txn.get(b"k").unwrap(), Some(Bytes::from_static(b"v")));
        assert_eq!(mvcc.watermark(), txn.read_ts);
        drop(txn);
        assert_eq!(mvcc.ts.lock().1.watermark(), None);
        db.close().unwrap();
        assert!(db.get(b"k").is_err());
        assert_eq!(mvcc.ts.lock().1.watermark(), None);
    }
}
