use std::{fs::OpenOptions, io::Write, ops::Bound::Included, sync::Arc};

use bytes::Bytes;
use tempfile::tempdir;

use super::harness::generate_sst_with_ts;
use crate::{
    CompactionOptions, LeveledCompactionOptions, LsmStorageOptions, MiniLsm,
    SimpleLeveledCompactionOptions, StorageIterator, TieredCompactionOptions, Transaction,
    internal_key::KeySlice,
};

fn leveled() -> CompactionOptions {
    CompactionOptions::Leveled(LeveledCompactionOptions {
        level_size_multiplier: 2,
        level0_file_num_compaction_trigger: 10,
        max_levels: 2,
        base_level_size_mb: 1,
    })
}

fn check_scan(txn: &Arc<Transaction>, key: &[u8]) {
    let iter = txn.scan(Included(key), Included(key)).unwrap();
    let expected = iter.is_valid().then(|| {
        assert_eq!(iter.key(), key);
        Bytes::copy_from_slice(iter.value())
    });
    assert_eq!(txn.get(key).unwrap(), expected);
}

#[test]
fn point_matches_scan_across_flush_compaction_and_reopen() {
    for strategy in [
        CompactionOptions::NoCompaction,
        leveled(),
        CompactionOptions::Simple(SimpleLeveledCompactionOptions {
            size_ratio_percent: 200,
            level0_file_num_compaction_trigger: 10,
            max_levels: 2,
        }),
        CompactionOptions::Tiered(TieredCompactionOptions {
            num_tiers: 10,
            max_size_amplification_percent: 200,
            size_ratio: 1,
            min_merge_width: 3,
            max_merge_width: None,
        }),
    ] {
        let dir = tempdir().unwrap();
        let mut opts = LsmStorageOptions::default_for_compaction_test(strategy);
        opts.enable_wal = true;
        opts.block_size = 128;
        let db = MiniLsm::open(&dir, opts.clone()).unwrap();
        let mut snapshots = vec![db.new_txn().unwrap()];
        for version in 1..=6 {
            db.put(b"a", b"first").unwrap();
            if version % 3 == 0 {
                db.delete(b"k").unwrap();
            } else {
                db.put(b"k", &[version; 96]).unwrap();
            }
            db.put(b"z", b"last").unwrap();
            db.flush_all().unwrap();
            snapshots.push(db.new_txn().unwrap());
        }
        let check = || {
            for txn in &snapshots {
                for key in [b"0", b"a", b"b", b"k", b"z", b"~"] {
                    check_scan(txn, key);
                }
            }
            assert_eq!(db.get(b"k").unwrap(), None);
            assert_eq!(snapshots[3].get(b"k").unwrap(), None);
            assert_eq!(snapshots[4].get(b"k").unwrap().unwrap().as_ref(), &[4; 96]);
        };
        check();
        db.force_full_compaction().unwrap();
        check();
        drop(snapshots);
        db.close().unwrap();
        let reopened = MiniLsm::open(&dir, opts).unwrap();
        assert_eq!(reopened.get(b"k").unwrap(), None);
        assert_eq!(
            reopened.get(b"z").unwrap(),
            Some(Bytes::from_static(b"last"))
        );
        reopened.close().unwrap();
    }
}

#[test]
fn compare_visible_versions_even_when_deeper_level_is_newer() {
    let dir = tempdir().unwrap();
    let db = MiniLsm::open(
        &dir,
        LsmStorageOptions::default_for_compaction_test(leveled()),
    )
    .unwrap();
    // L1 splits one user key across two internally disjoint files. L2
    // interleaves a newer delete and value with the L1 versions.
    {
        let mut state = db.inner.state.write();
        let state = Arc::make_mut(&mut state);
        for (id, versions) in [
            (10, vec![(90, "nine")]),
            (11, vec![(50, ""), (10, "one")]),
            (12, vec![(80, ""), (60, "six"), (30, "three")]),
        ] {
            let entries = versions
                .into_iter()
                .map(|(ts, v)| ((Bytes::from("k"), ts), Bytes::from(v)))
                .collect();
            let table =
                generate_sst_with_ts(id, dir.path().join(format!("test-{id}")), entries, None);
            state.sstables.insert(id, Arc::new(table));
        }
        state.levels = vec![(1, vec![10, 11]), (2, vec![12])];
    }
    for (ts, expected) in [
        (100, Some("nine")),
        (85, None),
        (75, Some("six")),
        (55, None),
        (45, Some("three")),
        (20, Some("one")),
        (5, None),
    ] {
        assert_eq!(
            db.inner.get_with_ts(b"k", ts).unwrap(),
            expected.map(Bytes::from),
            "ts={ts}"
        );
    }
    db.close().unwrap();
}

#[test]
fn block_boundary_and_false_positive_without_bloom() {
    let dir = tempdir().unwrap();
    let entries = (1..=8u8)
        .rev()
        .map(|v| {
            (
                (Bytes::from("prefix-k"), u64::from(v) * 10),
                Bytes::from(vec![v; 90]),
            )
        })
        .collect();
    let mut table = generate_sst_with_ts(1, dir.path().join("versions"), entries, None);
    table.bloom = None;
    assert_eq!(table.num_of_blocks(), 8);
    for ts in 0..=85 {
        let hit = table
            .lookup(KeySlice::from_slice(b"prefix-k", ts), 0)
            .unwrap();
        assert_eq!(
            hit.map(|it| it.key().ts()),
            (ts >= 10).then_some(ts / 10 * 10)
        );
    }
    let mut table = generate_sst_with_ts(
        2,
        dir.path().join("gap"),
        vec![
            ((Bytes::from("aa"), 1), Bytes::from("1")),
            ((Bytes::from("ac"), 1), Bytes::from("2")),
        ],
        None,
    );
    table.bloom = None;
    assert!(
        table
            .lookup(KeySlice::from_slice(b"ab", 1), 0)
            .unwrap()
            .is_none()
    );
}

#[test]
fn l0_short_circuits_visible_deletes_and_propagates_required_block_errors() {
    let dir = tempdir().unwrap();
    let opts = LsmStorageOptions::default_for_compaction_test(CompactionOptions::NoCompaction);
    let db = MiniLsm::open(&dir, opts).unwrap();
    db.put(b"k", b"old").unwrap();
    db.flush_all().unwrap();
    let snapshot = db.new_txn().unwrap();
    db.delete(b"k").unwrap();
    db.flush_all().unwrap();
    let old = db.inner.state.read().l0_sstables[1];
    OpenOptions::new()
        .write(true)
        .open(db.inner.path_of_sst(old))
        .unwrap()
        .write_all(&[0xff])
        .unwrap();
    assert_eq!(db.get(b"k").unwrap(), None);
    assert!(
        snapshot
            .get(b"k")
            .unwrap_err()
            .to_string()
            .contains("checksum")
    );
    db.close().unwrap();
}

#[test]
fn cached_block_survives_disk_damage_but_reload_checks_crc_and_can_retry() {
    let dir = tempdir().unwrap();
    let opts = LsmStorageOptions::default_for_compaction_test(CompactionOptions::NoCompaction);
    let db = MiniLsm::open(&dir, opts).unwrap();
    db.put(b"k", b"value").unwrap();
    db.flush_all().unwrap();
    let id = db.inner.state.read().l0_sstables[0];
    let cache = &db.inner.block_cache;
    let path = db.inner.path_of_sst(id);
    let original = std::fs::read(&path).unwrap();
    let expected = Some(Bytes::from_static(b"value"));
    assert!(!cache.contains_key(&(id, 0)));
    assert_eq!(db.get(b"k").unwrap(), expected);
    assert!(cache.contains_key(&(id, 0)));

    // Fault injection distinguishes a cache hit from another OS page-cache read.
    OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .write_all(&[original[0] ^ 1])
        .unwrap();
    assert_eq!(db.get(b"k").unwrap(), expected);
    #[cfg(feature = "quick-cache")]
    cache.remove(&(id, 0));
    #[cfg(not(feature = "quick-cache"))]
    cache.invalidate(&(id, 0));
    assert!(db.get(b"k").unwrap_err().to_string().contains("checksum"));
    assert!(!cache.contains_key(&(id, 0)));
    OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .write_all(&original[..1])
        .unwrap();
    assert_eq!(db.get(b"k").unwrap(), expected);
    assert!(cache.contains_key(&(id, 0)));
    db.close().unwrap();
}

#[test]
fn cached_blocks_are_isolated_by_file_block_and_database_open() {
    let dir = tempdir().unwrap();
    let mut opts = LsmStorageOptions::default_for_compaction_test(CompactionOptions::NoCompaction);
    opts.block_size = 128;
    let db = MiniLsm::open(&dir, opts.clone()).unwrap();
    let mut ids = Vec::new();
    for version in [1, 2] {
        db.put(b"a", &[version; 96]).unwrap();
        db.put(b"b", &[version + 2; 96]).unwrap();
        db.flush_all().unwrap();
        let id = db.inner.state.read().l0_sstables[0];
        ids.push(id);
        assert_eq!(db.get(b"a").unwrap().unwrap().as_ref(), &[version; 96]);
        assert_eq!(db.get(b"b").unwrap().unwrap().as_ref(), &[version + 2; 96]);
    }
    for id in ids {
        assert!(db.inner.block_cache.contains_key(&(id, 0)));
        assert!(db.inner.block_cache.contains_key(&(id, 1)));
    }
    db.force_full_compaction().unwrap();
    let id = db.inner.state.read().levels[0].1[0];
    assert_eq!(db.get(b"a").unwrap().unwrap().as_ref(), &[2; 96]);
    assert!(db.inner.block_cache.contains_key(&(id, 0)));
    db.close().unwrap();
    let reopened = MiniLsm::open(&dir, opts).unwrap();
    assert!(!reopened.inner.block_cache.contains_key(&(id, 0)));
    assert_eq!(reopened.get(b"a").unwrap().unwrap().as_ref(), &[2; 96]);
    assert!(reopened.inner.block_cache.contains_key(&(id, 0)));
    reopened.close().unwrap();
}

#[test]
fn concurrent_snapshots_share_one_block_but_not_visibility() {
    let dir = tempdir().unwrap();
    let opts = LsmStorageOptions::default_for_compaction_test(CompactionOptions::NoCompaction);
    let db = MiniLsm::open(&dir, opts).unwrap();
    db.put(b"k", b"old").unwrap();
    let old = db.new_txn().unwrap();
    db.delete(b"k").unwrap();
    let deleted = db.new_txn().unwrap();
    db.put(b"k", b"new").unwrap();
    db.flush_all().unwrap();
    let id = db.inner.state.read().l0_sstables[0];
    let start = std::sync::Barrier::new(6);
    std::thread::scope(|scope| {
        for _ in 0..6 {
            scope.spawn(|| {
                start.wait();
                for _ in 0..100 {
                    assert_eq!(old.get(b"k").unwrap(), Some(Bytes::from_static(b"old")));
                    assert_eq!(deleted.get(b"k").unwrap(), None);
                    assert_eq!(db.get(b"k").unwrap(), Some(Bytes::from_static(b"new")));
                }
            });
        }
    });
    assert!(db.inner.block_cache.contains_key(&(id, 0)));
    db.close().unwrap();
}

#[test]
fn snapshots_survive_block_cache_pressure() {
    let dir = tempdir().unwrap();
    let mut opts = LsmStorageOptions::default_for_compaction_test(CompactionOptions::NoCompaction);
    opts.block_size = 128;
    let db = MiniLsm::open_with_block_cache_capacity(&dir, opts, 1).unwrap();
    for key in 0..16u8 {
        db.put(&[key], &[key; 96]).unwrap();
    }
    db.flush_all().unwrap();
    let old = db.new_txn().unwrap();
    let retained = old.get(&[0]).unwrap().unwrap();
    for key in 0..16u8 {
        if key % 2 == 0 {
            db.delete(&[key]).unwrap();
        } else {
            db.put(&[key], &[key + 16; 96]).unwrap();
        }
    }
    db.flush_all().unwrap();
    for pass in 0..2 {
        if pass == 1 {
            db.force_full_compaction().unwrap();
        }
        for key in (0..16u8).rev() {
            let expected = (key % 2 != 0).then(|| Bytes::from(vec![key + 16; 96]));
            assert_eq!(db.get(&[key]).unwrap(), expected);
            assert_eq!(old.get(&[key]).unwrap().unwrap().as_ref(), &[key; 96]);
        }
    }
    assert_eq!(retained.as_ref(), &[0; 96]);
    db.close().unwrap();
}

#[test]
fn point_values_share_large_ranges_but_release_small_ones() {
    let dir = tempdir().unwrap();
    let mut opts = LsmStorageOptions::default_for_compaction_test(CompactionOptions::NoCompaction);
    opts.block_size = 4096;
    let db = MiniLsm::open(&dir, opts).unwrap();
    db.put(b"prefix-a", b"tiny").unwrap();
    db.put(b"prefix-b", &[42; 2048]).unwrap();
    db.put(b"prefix-c", b"trailer").unwrap();
    db.flush_all().unwrap();

    let id = db.inner.state.read().l0_sstables[0];
    let large = db.get(b"prefix-b").unwrap().unwrap();
    let small = db.get(b"prefix-a").unwrap().unwrap();
    let block = db.inner.block_cache.get(&(id, 0)).unwrap();
    let range = block.data.as_ptr_range();
    assert!(range.contains(&large.as_ptr()));
    assert!(!range.contains(&small.as_ptr()));
    let txn = db.new_txn().unwrap();
    db.delete(b"prefix-b").unwrap();
    assert_eq!(db.get(b"prefix-b").unwrap(), None);
    assert_eq!(
        txn.get(b"prefix-b").unwrap().unwrap().as_ptr(),
        large.as_ptr()
    );
    drop(txn);
    drop(block);
    db.flush_all().unwrap();
    db.force_full_compaction().unwrap();
    db.close().unwrap();
    drop(db);
    assert_eq!(large.as_ref(), &[42; 2048]);
    assert_eq!(small.as_ref(), b"tiny");
}
