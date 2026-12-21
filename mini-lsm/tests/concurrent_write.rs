use std::sync::Barrier;
use std::thread;

use anyhow::Result;
use mini_lsm::{CompactionOptions, LsmStorageOptions, MiniLsm, WriteBatchRecord};

fn options(wal: bool) -> LsmStorageOptions {
    LsmStorageOptions {
        block_size: 4096,
        target_sst_size: 16 << 20,
        num_memtable_limit: 4,
        compaction_options: CompactionOptions::NoCompaction,
        enable_wal: wal,
        serializable: false,
    }
}

#[test]
fn concurrent_batches_keep_snapshots_and_reopen_consistent() -> Result<()> {
    const WRITERS: u8 = 4;
    const LAST: u8 = 100;
    for wal in [false, true] {
        let dir = tempfile::tempdir()?;
        let db = MiniLsm::open(&dir, options(wal))?;
        db.write_batch(&[
            WriteBatchRecord::Put(b"a", b"0"),
            WriteBatchRecord::Put(b"b", b"0"),
        ])?;
        let old = db.new_txn()?;
        let start = Barrier::new(WRITERS as usize + 1);
        thread::scope(|scope| {
            for id in 0..WRITERS {
                let (db, start) = (&db, &start);
                scope.spawn(move || {
                    start.wait();
                    for seq in 1..=LAST {
                        let value = [id, seq];
                        // Two contended keys and one private key identify the same commit.
                        db.write_batch(&[
                            WriteBatchRecord::Put(&b"a"[..], &value[..]),
                            WriteBatchRecord::Put(b"b", &value),
                            WriteBatchRecord::Put(&[id], &value),
                        ])
                        .unwrap();
                    }
                });
            }
            start.wait();
            for _ in 0..LAST {
                let view = db.new_txn().unwrap();
                let a = view.get(b"a").unwrap().unwrap();
                thread::yield_now();
                assert_eq!(view.get(b"b").unwrap().unwrap(), a);
            }
        });
        for key in [b"a", b"b"] {
            assert_eq!(old.get(key)?.unwrap().as_ref(), b"0");
        }
        drop(old);
        let winner = db.get(b"a")?.unwrap();
        assert_eq!(winner.len(), 2);
        assert!(winner[0] < WRITERS);
        assert_eq!(winner[1], LAST);
        let check = |db: &MiniLsm| -> Result<()> {
            for key in [b"a", b"b"] {
                assert_eq!(db.get(key)?.unwrap(), winner);
            }
            for id in 0..WRITERS {
                assert_eq!(db.get(&[id])?.unwrap().as_ref(), &[id, LAST]);
            }
            Ok(())
        };
        check(&db)?;
        db.close()?;
        drop(db);
        let reopened = MiniLsm::open(&dir, options(wal))?;
        check(&reopened)?;
        reopened.close()?;
    }
    Ok(())
}
