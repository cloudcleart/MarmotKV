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
