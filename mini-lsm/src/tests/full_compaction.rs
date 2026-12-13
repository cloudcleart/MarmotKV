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
    ops::Bound,
    path::Path,
    sync::{Arc, Barrier},
};

use self::harness::{
    check_iter_result_by_key, check_lsm_iter_result_by_key, construct_merge_iterator_over_storage,
    sync,
};
use bytes::Bytes;
use tempfile::tempdir;

use super::*;
use crate::table::SstConcatIterator;
use crate::{
    db::compaction::{
        CompactionOptions, LeveledCompactionOptions, SimpleLeveledCompactionOptions,
        TieredCompactionOptions,
    },
    db::engine::{LsmStorageInner, LsmStorageOptions, MiniLsm},
    db::manifest::ManifestRecord,
    internal_key::{KeySlice, TS_ENABLED},
    iterators::StorageIterator,
    table::{SsTable, SsTableBuilder},
};

#[test]
fn test_full_compaction_reopens_all_layouts_and_empty_output() {
    for strategy in [
        CompactionOptions::NoCompaction,
        CompactionOptions::Leveled(LeveledCompactionOptions {
            level_size_multiplier: 2,
            level0_file_num_compaction_trigger: 8,
            max_levels: 4,
            base_level_size_mb: 1,
        }),
        CompactionOptions::Simple(SimpleLeveledCompactionOptions {
            size_ratio_percent: 200,
            level0_file_num_compaction_trigger: 8,
            max_levels: 4,
        }),
        CompactionOptions::Tiered(TieredCompactionOptions {
            num_tiers: 8,
            max_size_amplification_percent: 200,
            size_ratio: 1,
            min_merge_width: 2,
            max_merge_width: Some(2),
        }),
    ] {
        let dir = tempdir().unwrap();
        let mut options = LsmStorageOptions::default_for_compaction_test(strategy);
        options.enable_wal = true;
        let db = MiniLsm::open(&dir, options.clone()).unwrap();
        db.force_full_compaction().unwrap();
        db.put(b"keep", b"old").unwrap();
        db.put(b"gone", b"old").unwrap();
        db.flush_all().unwrap();
        db.force_full_compaction().unwrap();

        db.put(b"keep", b"new").unwrap();
        db.flush_all().unwrap();
        db.delete(b"gone").unwrap();
        db.flush_all().unwrap();
        db.force_full_compaction().unwrap();
        let stats = db.storage_stats();
        assert_eq!(stats.l0_sst_count, 0);
        assert_eq!(stats.total_sst_count, 1);
        assert_eq!(stats.level_sst_counts.last().unwrap().1, 1);
        db.close().unwrap();

        let db = MiniLsm::open(&dir, options.clone()).unwrap();
        assert_eq!(db.storage_stats().level_sst_counts, stats.level_sst_counts);
        assert_eq!(db.get(b"keep").unwrap(), Some(Bytes::from_static(b"new")));
        assert_eq!(db.get(b"gone").unwrap(), None);
        db.delete(b"keep").unwrap();
        db.flush_all().unwrap();
        db.force_full_compaction().unwrap();
        assert_eq!(db.storage_stats().total_sst_count, 0);
        db.close().unwrap();

        let db = MiniLsm::open(&dir, options).unwrap();
        assert_eq!(db.storage_stats().total_sst_count, 0);
        assert_eq!(db.get(b"keep").unwrap(), None);
        assert_eq!(db.get(b"gone").unwrap(), None);
    }
}

#[test]
fn test_legacy_full_compaction_replay_keeps_concurrent_flush() {
    let dir = tempdir().unwrap();
    let db =
        LsmStorageInner::open(&dir, LsmStorageOptions::default_for_no_compaction_test()).unwrap();
    let mut layout = db.state.read().as_ref().clone();
    layout.l0_sstables = vec![5, 3, 2];
    layout.levels[0].1 = vec![1];
    let record: ManifestRecord = serde_json::from_str(
        r#"{"Compaction":[{"ForceFullCompaction":{"l0_sstables":[3,2],"l1_sstables":[1]}},[4]]}"#,
    )
    .unwrap();
    let ManifestRecord::Compaction(task, output) = record else {
        panic!("expected compaction")
    };
    let (replayed, removed) = db
        .compaction_controller
        .apply_compaction_result(&layout, &task, &output, true)
        .unwrap();
    assert_eq!(replayed.l0_sstables, [5]);
    assert_eq!(replayed.levels, [(1, vec![4])]);
    assert_eq!(removed, [3, 2, 1]);
}

#[test]
fn test_manual_and_background_compaction_race_with_flush() {
    let dir = tempdir().unwrap();
    let options = LsmStorageOptions::default_for_compaction_test(CompactionOptions::Simple(
        SimpleLeveledCompactionOptions {
            size_ratio_percent: 200,
            level0_file_num_compaction_trigger: 2,
            max_levels: 3,
        },
    ));
    let db = MiniLsm::open(&dir, options.clone()).unwrap();
    for key in [b"a", b"b"] {
        db.put(key, key).unwrap();
        db.flush_all().unwrap();
    }
    db.put(b"a", b"latest").unwrap();
    let start = Barrier::new(3);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            start.wait();
            db.inner.trigger_compaction().unwrap();
        });
        scope.spawn(|| {
            start.wait();
            db.force_full_compaction().unwrap();
        });
        start.wait();
        db.flush_all().unwrap();
    });
    db.close().unwrap();
    let db = MiniLsm::open(&dir, options).unwrap();
    assert_eq!(db.get(b"a").unwrap(), Some(Bytes::from_static(b"latest")));
    assert_eq!(db.get(b"b").unwrap(), Some(Bytes::from_static(b"b")));
}

#[test]
fn test_full_compaction_merges_l0_into_level() {
    // Use the raw merge iterator here so the compaction result is checked independently.
    let dir = tempdir().unwrap();
    let storage = Arc::new(
        LsmStorageInner::open(&dir, LsmStorageOptions::default_for_no_compaction_test()).unwrap(),
    );
    #[allow(clippy::let_unit_value)]
    let _txn = storage.new_txn().unwrap();
    storage.put(b"0", b"v1").unwrap();
    sync(&storage);
    storage.put(b"0", b"v2").unwrap();
    storage.put(b"1", b"v2").unwrap();
    storage.put(b"2", b"v2").unwrap();
    sync(&storage);
    storage.delete(b"0").unwrap();
    storage.delete(b"2").unwrap();
    sync(&storage);
    assert_eq!(storage.state.read().l0_sstables.len(), 3);
    let mut iter = construct_merge_iterator_over_storage(&storage.state.read());
    if TS_ENABLED {
        check_iter_result_by_key(
            &mut iter,
            vec![
                (Bytes::from_static(b"0"), Bytes::from_static(b"")),
                (Bytes::from_static(b"0"), Bytes::from_static(b"v2")),
                (Bytes::from_static(b"0"), Bytes::from_static(b"v1")),
                (Bytes::from_static(b"1"), Bytes::from_static(b"v2")),
                (Bytes::from_static(b"2"), Bytes::from_static(b"")),
                (Bytes::from_static(b"2"), Bytes::from_static(b"v2")),
            ],
        );
    } else {
        check_iter_result_by_key(
            &mut iter,
            vec![
                (Bytes::from_static(b"0"), Bytes::from_static(b"")),
                (Bytes::from_static(b"1"), Bytes::from_static(b"v2")),
                (Bytes::from_static(b"2"), Bytes::from_static(b"")),
            ],
        );
    }
    storage.force_full_compaction().unwrap();
    assert!(storage.state.read().l0_sstables.is_empty());
    let mut iter = construct_merge_iterator_over_storage(&storage.state.read());
    if TS_ENABLED {
        check_iter_result_by_key(
            &mut iter,
            vec![
                (Bytes::from_static(b"0"), Bytes::from_static(b"")),
                (Bytes::from_static(b"0"), Bytes::from_static(b"v2")),
                (Bytes::from_static(b"0"), Bytes::from_static(b"v1")),
                (Bytes::from_static(b"1"), Bytes::from_static(b"v2")),
                (Bytes::from_static(b"2"), Bytes::from_static(b"")),
                (Bytes::from_static(b"2"), Bytes::from_static(b"v2")),
            ],
        );
    } else {
        check_iter_result_by_key(
            &mut iter,
            vec![(Bytes::from_static(b"1"), Bytes::from_static(b"v2"))],
        );
    }
    storage.put(b"0", b"v3").unwrap();
    storage.put(b"2", b"v3").unwrap();
    sync(&storage);
    storage.delete(b"1").unwrap();
    sync(&storage);
    let mut iter = construct_merge_iterator_over_storage(&storage.state.read());
    if TS_ENABLED {
        check_iter_result_by_key(
            &mut iter,
            vec![
                (Bytes::from_static(b"0"), Bytes::from_static(b"v3")),
                (Bytes::from_static(b"0"), Bytes::from_static(b"")),
                (Bytes::from_static(b"0"), Bytes::from_static(b"v2")),
                (Bytes::from_static(b"0"), Bytes::from_static(b"v1")),
                (Bytes::from_static(b"1"), Bytes::from_static(b"")),
                (Bytes::from_static(b"1"), Bytes::from_static(b"v2")),
                (Bytes::from_static(b"2"), Bytes::from_static(b"v3")),
                (Bytes::from_static(b"2"), Bytes::from_static(b"")),
                (Bytes::from_static(b"2"), Bytes::from_static(b"v2")),
            ],
        );
    } else {
        check_iter_result_by_key(
            &mut iter,
            vec![
                (Bytes::from_static(b"0"), Bytes::from_static(b"v3")),
                (Bytes::from_static(b"1"), Bytes::from_static(b"")),
                (Bytes::from_static(b"2"), Bytes::from_static(b"v3")),
            ],
        );
    }
    storage.force_full_compaction().unwrap();
    assert!(storage.state.read().l0_sstables.is_empty());
    let mut iter = construct_merge_iterator_over_storage(&storage.state.read());
    if TS_ENABLED {
        check_iter_result_by_key(
            &mut iter,
            vec![
                (Bytes::from_static(b"0"), Bytes::from_static(b"v3")),
                (Bytes::from_static(b"0"), Bytes::from_static(b"")),
                (Bytes::from_static(b"0"), Bytes::from_static(b"v2")),
                (Bytes::from_static(b"0"), Bytes::from_static(b"v1")),
                (Bytes::from_static(b"1"), Bytes::from_static(b"")),
                (Bytes::from_static(b"1"), Bytes::from_static(b"v2")),
                (Bytes::from_static(b"2"), Bytes::from_static(b"v3")),
                (Bytes::from_static(b"2"), Bytes::from_static(b"")),
                (Bytes::from_static(b"2"), Bytes::from_static(b"v2")),
            ],
        );
    } else {
        check_iter_result_by_key(
            &mut iter,
            vec![
                (Bytes::from_static(b"0"), Bytes::from_static(b"v3")),
                (Bytes::from_static(b"2"), Bytes::from_static(b"v3")),
            ],
        );
    }
}

fn generate_concat_sst(
    start_key: usize,
    end_key: usize,
    dir: impl AsRef<Path>,
    id: usize,
) -> SsTable {
    let mut builder = SsTableBuilder::new(128);
    for idx in start_key..end_key {
        let key = format!("{:05}", idx);
        builder.add(
            KeySlice::for_testing_from_slice_no_ts(key.as_bytes()),
            b"test",
        );
    }
    let path = dir.as_ref().join(format!("{id}.sst"));
    builder.build_for_test(path).unwrap()
}

#[test]
fn test_concat_iterator_over_non_overlapping_ssts() {
    let dir = tempdir().unwrap();
    let mut sstables = Vec::new();
    for i in 1..=10 {
        sstables.push(Arc::new(generate_concat_sst(
            i * 10,
            (i + 1) * 10,
            dir.path(),
            i,
        )));
    }
    for key in 0..120 {
        let iter = SstConcatIterator::create_and_seek_to_key(
            sstables.clone(),
            KeySlice::for_testing_from_slice_no_ts(format!("{:05}", key).as_bytes()),
        )
        .unwrap();
        if key < 10 {
            assert!(iter.is_valid());
            assert_eq!(iter.key().for_testing_key_ref(), b"00010");
        } else if key >= 110 {
            assert!(!iter.is_valid());
        } else {
            assert!(iter.is_valid());
            assert_eq!(
                iter.key().for_testing_key_ref(),
                format!("{:05}", key).as_bytes()
            );
        }
    }
    let iter = SstConcatIterator::create_and_seek_to_first(sstables.clone()).unwrap();
    assert!(iter.is_valid());
    assert_eq!(iter.key().for_testing_key_ref(), b"00010");
}

#[test]
fn test_reads_after_repeated_full_compaction() {
    let dir = tempdir().unwrap();
    let storage = Arc::new(
        LsmStorageInner::open(&dir, LsmStorageOptions::default_for_no_compaction_test()).unwrap(),
    );
    storage.put(b"0", b"2333333").unwrap();
    storage.put(b"00", b"2333333").unwrap();
    storage.put(b"4", b"23").unwrap();
    sync(&storage);

    storage.delete(b"4").unwrap();
    sync(&storage);

    storage.force_full_compaction().unwrap();
    assert!(storage.state.read().l0_sstables.is_empty());
    assert!(!storage.state.read().levels[0].1.is_empty());

    storage.put(b"1", b"233").unwrap();
    storage.put(b"2", b"2333").unwrap();
    sync(&storage);

    storage.put(b"00", b"2333").unwrap();
    storage.put(b"3", b"23333").unwrap();
    storage.delete(b"1").unwrap();
    sync(&storage);
    storage.force_full_compaction().unwrap();

    assert!(storage.state.read().l0_sstables.is_empty());
    assert!(!storage.state.read().levels[0].1.is_empty());

    check_lsm_iter_result_by_key(
        &mut storage.scan(Bound::Unbounded, Bound::Unbounded).unwrap(),
        vec![
            (Bytes::from("0"), Bytes::from("2333333")),
            (Bytes::from("00"), Bytes::from("2333")),
            (Bytes::from("2"), Bytes::from("2333")),
            (Bytes::from("3"), Bytes::from("23333")),
        ],
    );

    assert_eq!(
        storage.get(b"0").unwrap(),
        Some(Bytes::from_static(b"2333333"))
    );
    assert_eq!(
        storage.get(b"00").unwrap(),
        Some(Bytes::from_static(b"2333"))
    );
    assert_eq!(
        storage.get(b"2").unwrap(),
        Some(Bytes::from_static(b"2333"))
    );
    assert_eq!(
        storage.get(b"3").unwrap(),
        Some(Bytes::from_static(b"23333"))
    );
    assert_eq!(storage.get(b"4").unwrap(), None);
    assert_eq!(storage.get(b"--").unwrap(), None);
    assert_eq!(storage.get(b"555").unwrap(), None);
}
