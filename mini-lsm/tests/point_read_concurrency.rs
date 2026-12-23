//! Exercise standalone reads and registered snapshots during layout changes.
use std::ops::Bound::Unbounded;
use std::sync::Barrier;
use std::thread;

use anyhow::Result;
use bytes::Bytes;
use mini_lsm::WriteBatchRecord::{Del, Put};
use mini_lsm::{CompactionOptions, LsmStorageOptions, MiniLsm, StorageIterator};

const VERSION: &[u8] = b"item/0";
const PAYLOAD: &[u8] = b"item/1";
const READERS: usize = 6;

fn payload(version: u8) -> Option<Bytes> {
    // Mix tombstones, copied values and shared block slices.
    match version % 3 {
        0 => None,
        1 => Some(Bytes::from(vec![version; 192])),
        _ => Some(Bytes::from(vec![version; 8])),
    }
}

fn publish(db: &MiniLsm, version: u8) -> Result<()> {
    let value = payload(version);
    let update = match value.as_deref() {
        Some(data) => Put(PAYLOAD, data),
        None => Del(PAYLOAD),
    };
    db.write_batch(&[Put(VERSION, &[version]), update])
}

fn version(db: &MiniLsm) -> u8 {
    db.get(VERSION).unwrap().unwrap()[0]
}

#[test]
fn point_reads_during_overwrites_deletes_flush_and_compaction() -> Result<()> {
    for serializable in [false, true] {
        let dir = tempfile::tempdir()?;
        let options = LsmStorageOptions {
            block_size: 256,
            target_sst_size: 4096,
            num_memtable_limit: 4,
            compaction_options: CompactionOptions::NoCompaction,
            enable_wal: true,
            serializable,
        };
        let db = MiniLsm::open_with_block_cache_capacity(&dir, options.clone(), 1)?;
        publish(&db, 1)?;
        db.flush_all()?;
        let retained = db.get(PAYLOAD)?;
        for base in [1, 21, 41, 61] {
            let old = db.new_txn()?;
            let start = Barrier::new(READERS + 2);
            thread::scope(|scope| {
                scope.spawn(|| {
                    start.wait();
                    for v in base + 1..=base + 20 {
                        publish(&db, v).unwrap();
                        thread::yield_now();
                    }
                });
                scope.spawn(|| {
                    start.wait();
                    db.flush_all().unwrap();
                    db.force_full_compaction().unwrap();
                });
                for _ in 0..READERS {
                    scope.spawn(|| {
                        start.wait();
                        let mut last = base;
                        for _ in 0..64 {
                            // Separate Gets may straddle a commit. The payload must
                            // match some version between the two marker reads.
                            let before = version(&db);
                            let value = db.get(PAYLOAD).unwrap();
                            let after = version(&db);
                            assert!(last <= before && before <= after && after <= base + 20);
                            assert!((before..=after).any(|v| payload(v) == value));
                            last = after;

                            // A single transaction must see exactly one batch.
                            let view = db.new_txn().unwrap();
                            let v = view.get(VERSION).unwrap().unwrap()[0];
                            assert!(v >= after);
                            assert_eq!(view.get(PAYLOAD).unwrap(), payload(v));
                            assert_eq!(old.get(PAYLOAD).unwrap(), payload(base));
                        }
                    });
                }
            });
            db.flush_all()?;
            db.force_full_compaction()?;
            assert_eq!(old.get(PAYLOAD)?, payload(base));
            assert_eq!(version(&db), base + 20);
            assert_eq!(db.get(PAYLOAD)?, payload(base + 20));
        }
        db.force_full_compaction()?;
        db.close()?;
        drop(db);

        let reopened = MiniLsm::open(&dir, options)?;
        assert_eq!(version(&reopened), 81);
        assert_eq!(reopened.get(PAYLOAD)?, None);
        let mut scan = reopened.scan(Unbounded, Unbounded)?;
        assert!(scan.is_valid());
        assert_eq!((scan.key(), scan.value()), (VERSION, &[81][..]));
        scan.next()?;
        assert!(!scan.is_valid());
        drop(scan);
        reopened.close()?;
        assert_eq!(retained, payload(1));
    }
    Ok(())
}
