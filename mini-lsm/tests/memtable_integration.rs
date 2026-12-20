use std::ops::Bound::{Excluded, Included, Unbounded};

use mini_lsm::{CompactionOptions, LsmStorageOptions, MiniLsm, StorageIterator};
use tempfile::tempdir;

fn options() -> LsmStorageOptions {
    LsmStorageOptions {
        block_size: 4096,
        target_sst_size: 2 << 20,
        num_memtable_limit: 3,
        compaction_options: CompactionOptions::NoCompaction,
        enable_wal: true,
        serializable: false,
    }
}

#[test]
fn local_updates_and_empty_ranges_respect_snapshot() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let db = MiniLsm::open(&dir, options())?;
    db.put(b"k", b"old")?;
    db.put(b"z", b"tail")?;
    let snapshot = db.new_txn()?;
    let txn = db.new_txn()?;
    txn.put(b"k", b"first");
    txn.delete(b"k");
    assert!(txn.get(b"k")?.is_none());
    txn.put(b"k", b"last");
    assert_eq!(txn.get(b"k")?.as_deref(), Some(&b"last"[..]));
    let key = &b"k"[..];
    for (lower, upper) in [
        (Included(key), Excluded(key)),
        (Excluded(key), Included(key)),
        (Excluded(key), Excluded(key)),
    ] {
        assert!(!txn.scan(lower, upper)?.is_valid());
    }
    let mut scan = txn.scan(Included(key), Included(key))?;
    assert_eq!(scan.key(), key);
    assert_eq!(scan.value(), b"last");
    scan.next()?;
    assert!(!scan.is_valid());
    drop(scan);
    txn.commit()?;
    assert_eq!(snapshot.get(key)?.as_deref(), Some(&b"old"[..]));
    assert_eq!(db.get(key)?.as_deref(), Some(&b"last"[..]));
    drop(snapshot);
    db.close()
}

#[test]
fn wal_replay_and_flush_preserve_versions_and_deletes() -> anyhow::Result<()> {
    let dir = tempdir()?;
    {
        let db = MiniLsm::open(&dir, options())?;
        db.put(b"b", b"old")?;
        db.put(b"a", b"gone")?;
        db.put(b"b", b"new")?;
        db.delete(b"a")?;
        db.sync()?;
        db.close()?;
    }
    for flush in [true, false] {
        let db = MiniLsm::open(&dir, options())?;
        assert!(db.get(b"a")?.is_none());
        let mut scan = db.scan(Unbounded, Unbounded)?;
        if flush {
            db.flush_all()?;
        }
        assert_eq!(scan.key(), b"b");
        assert_eq!(scan.value(), b"new");
        scan.next()?;
        assert!(!scan.is_valid());
        drop(scan);
        db.close()?;
    }
    Ok(())
}

#[test]
fn empty_keys_never_reach_storage_or_hide_valid_keys() -> anyhow::Result<()> {
    use mini_lsm::WriteBatchRecord::{Del, Put};

    for serializable in [false, true] {
        for enable_wal in [false, true] {
            let dir = tempdir()?;
            let config = || LsmStorageOptions {
                serializable,
                enable_wal,
                ..options()
            };
            let db = MiniLsm::open(&dir, config())?;
            db.put(b"a", b"ok")?;
            let size = db.storage_stats().active_memtable_bytes;
            assert!(db.put(b"", b"x").is_err());
            assert!(db.delete(b"").is_err());

            let valid = &b"a"[..];
            let empty = &b""[..];
            assert!(db.write_batch(&[Del(valid), Put(empty, b"x")]).is_err());
            assert!(db.write_batch(&[Put(valid, b"bad"), Del(empty)]).is_err());
            for delete in [false, true] {
                let txn = db.new_txn()?;
                txn.put(b"b", b"local");
                if delete {
                    txn.delete(empty);
                } else {
                    txn.put(empty, b"x");
                }
                assert!(txn.get(empty)?.is_none());
                assert_eq!(txn.scan(Unbounded, Unbounded)?.key(), valid);
                assert!(txn.commit().is_err());
            }
            assert_eq!(db.storage_stats().active_memtable_bytes, size);
            let check = |db: &MiniLsm| -> anyhow::Result<()> {
                assert_eq!(db.get(valid)?.as_deref(), Some(&b"ok"[..]));
                assert!(db.get(empty)?.is_none());
                assert!(db.get(b"b")?.is_none());
                let mut scan = db.scan(Unbounded, Unbounded)?;
                assert!(scan.is_valid());
                assert_eq!(scan.key(), valid);
                scan.next()?;
                assert!(!scan.is_valid());
                Ok(())
            };
            check(&db)?;
            if enable_wal {
                db.sync()?;
            } else {
                db.flush_all()?;
            }
            db.close()?;
            drop(db);
            let db = MiniLsm::open(&dir, config())?;
            check(&db)?;
            db.flush_all()?;
            check(&db)?;
            db.close()?;
        }
    }
    Ok(())
}
