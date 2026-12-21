//! Integration checks for concurrent publication, rotation and recovery.
use std::ops::Bound::Unbounded;
use std::process::Command;
use std::sync::Barrier;
use std::thread;

use anyhow::Result;
use mini_lsm::WriteBatchRecord::{Del, Put};
use mini_lsm::{CompactionOptions, LsmStorageOptions, MiniLsm, StorageIterator};

fn options(wal: bool) -> LsmStorageOptions {
    LsmStorageOptions {
        block_size: 4096,
        target_sst_size: 4096,
        num_memtable_limit: 3,
        compaction_options: CompactionOptions::NoCompaction,
        enable_wal: wal,
        serializable: false,
    }
}

#[test]
fn overlapping_batches_and_manual_flush_preserve_snapshots() -> Result<()> {
    for wal in [false, true] {
        let dir = tempfile::tempdir()?;
        let db = MiniLsm::open(&dir, options(wal))?;
        db.write_batch(&[Put(b"a", b"0"), Put(b"b", b"0")])?;
        let old = db.new_txn()?;
        let start = Barrier::new(10);
        thread::scope(|scope| {
            for writer in 0..8u8 {
                let (db, start) = (&db, &start);
                scope.spawn(move || {
                    start.wait();
                    for seq in 0..64u8 {
                        let value = [writer, seq];
                        let private = [b'x', writer, seq];
                        let mut batch = vec![Put(&private[..], &value[..])];
                        if seq % 3 == 0 {
                            batch.extend([Del(&b"a"[..]), Del(&b"b"[..])]);
                        } else {
                            batch.extend([Put(&b"a"[..], &value[..]), Put(b"b", &value)]);
                        }
                        db.write_batch(&batch).unwrap();
                        assert_eq!(db.get(&private).unwrap().unwrap().as_ref(), &value);
                    }
                });
            }
            scope.spawn(|| {
                start.wait();
                for _ in 0..4 {
                    db.force_flush().unwrap();
                    db.flush_all().unwrap();
                }
            });
            start.wait();
            for _ in 0..80 {
                let view = db.new_txn().unwrap();
                let a = view.get(b"a").unwrap();
                thread::yield_now();
                assert_eq!(a, view.get(b"b").unwrap());
            }
        });
        let mut scan = old.scan(Unbounded, Unbounded)?;
        for key in [b"a", b"b"] {
            assert!(scan.is_valid());
            assert_eq!(scan.key(), key);
            assert_eq!(scan.value(), b"0");
            scan.next()?;
        }
        assert!(!scan.is_valid());
        drop(scan);
        drop(old);
        assert!(db.get(b"a")?.is_none() && db.get(b"b")?.is_none());
        db.close()?;
        drop(db);
        let reopened = MiniLsm::open(&dir, options(wal))?;
        assert!(reopened.get(b"a")?.is_none() && reopened.get(b"b")?.is_none());
        for writer in 0..8 {
            for seq in 0..64 {
                let key = [b'x', writer, seq];
                assert_eq!(reopened.get(&key)?.unwrap().as_ref(), &key[1..]);
            }
        }
        reopened.close()?;
    }
    Ok(())
}

#[test]
fn synced_batches_survive_process_exit_without_close() -> Result<()> {
    const CHILD: &str = "MINI_LSM_SYNC_EXIT_TEST_DIR";
    let mut opts = options(true);
    opts.target_sst_size = 1 << 20;
    if let Some(dir) = std::env::var_os(CHILD) {
        let db = MiniLsm::open(dir, opts)?;
        thread::scope(|scope| {
            for id in 0..8u8 {
                let db = &db;
                scope.spawn(move || {
                    for seq in 0..64 {
                        let value = [id, seq];
                        db.write_batch(&[Put(&[id, 0], &value), Put(&[id, 1], &value)])
                            .unwrap();
                    }
                });
            }
        });
        db.sync()?;
        // Bypass MiniLsm::drop and the normal shutdown path.
        std::process::exit(0);
    }
    let dir = tempfile::tempdir()?;
    let status = Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "synced_batches_survive_process_exit_without_close",
        ])
        .env(CHILD, dir.path())
        .status()?;
    assert!(status.success());
    let db = MiniLsm::open(&dir, opts.clone())?;
    let before = db.new_txn()?;
    for id in 0..8 {
        for key in [[id, 0], [id, 1]] {
            assert_eq!(db.get(&key)?.unwrap().as_ref(), &[id, 63]);
            db.put(&key, b"next")?;
            assert_eq!(before.get(&key)?.unwrap().as_ref(), &[id, 63]);
        }
    }
    drop(before);
    db.close()?;
    drop(db);
    let db = MiniLsm::open(&dir, opts)?;
    for id in 0..8 {
        for key in [[id, 0], [id, 1]] {
            assert_eq!(db.get(&key)?.unwrap().as_ref(), b"next");
        }
    }
    db.close()
}
