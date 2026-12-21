//! Exercise public writes and inspect the persisted batch boundaries independently.
use std::{fs, sync::Barrier, thread};

use anyhow::Result;
use bytes::Buf;
use mini_lsm::{CompactionOptions, LsmStorageOptions, MiniLsm, WriteBatchRecord::Put};

fn options() -> LsmStorageOptions {
    LsmStorageOptions {
        block_size: 4096,
        target_sst_size: 16 << 20,
        num_memtable_limit: 4,
        compaction_options: CompactionOptions::NoCompaction,
        enable_wal: true,
        serializable: false,
    }
}

#[test]
fn concurrent_requests_keep_separate_ordered_wal_frames() -> Result<()> {
    const WRITERS: u8 = 24;
    const REQUESTS: u8 = 40;
    let dir = tempfile::tempdir()?;
    let db = MiniLsm::open(&dir, options())?;
    let start = Barrier::new(WRITERS.into());
    thread::scope(|scope| {
        for id in 0..WRITERS {
            let (db, start) = (&db, &start);
            scope.spawn(move || {
                start.wait();
                for seq in 0..REQUESTS {
                    let key = [id, seq];
                    if seq == 10 {
                        assert!(
                            db.write_batch(&[Put(&b"invalid"[..], &key[..]), Put(b"", &key)])
                                .is_err()
                        );
                    }
                    db.write_batch(&[Put(&key, &key), Put(b"kv", &key)])
                        .unwrap();
                }
            });
        }
    });
    assert!(db.get(b"invalid")?.is_none());
    let last = db.get(b"kv")?.unwrap();
    db.sync()?;
    let wal = fs::read(dir.path().join("00000.wal"))?;
    let mut frames = wal.as_slice();
    let mut next = [0; WRITERS as usize];
    let mut final_value = [0; 2];
    for ts in 1..=u64::from(WRITERS) * u64::from(REQUESTS) {
        let len = frames.get_u32() as usize;
        let mut body = &frames[..len];
        frames.advance(len);
        assert_eq!(crc32fast::hash(body), frames.get_u32());
        for index in 0..2 {
            assert_eq!(body.get_u16(), 2);
            let key = body.get_u16().to_be_bytes();
            assert_eq!(body.get_u64(), ts);
            assert_eq!(body.get_u16(), 2);
            let value = body.get_u16().to_be_bytes();
            if index == 0 {
                assert_eq!(key, value);
                let count = &mut next[key[0] as usize];
                assert_eq!(key[1], *count);
                *count += 1;
                final_value = key;
            } else {
                assert_eq!(&key, b"kv");
                assert_eq!(value, final_value);
            }
        }
        assert!(body.is_empty());
    }
    assert!(frames.is_empty());
    assert_eq!(next, [REQUESTS; WRITERS as usize]);
    assert_eq!(last.as_ref(), &final_value);
    db.close()?;
    drop(db);
    let db = MiniLsm::open(&dir, options())?;
    assert_eq!(db.get(b"kv")?.unwrap(), last);
    assert!(db.get(b"invalid")?.is_none());
    for id in 0..WRITERS {
        for seq in 0..REQUESTS {
            let key = [id, seq];
            assert_eq!(db.get(&key)?.unwrap().as_ref(), &key);
        }
    }
    db.close()
}

#[test]
fn invalid_wal_lengths_do_not_poison_writes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = MiniLsm::open(&dir, options())?;
    let large = vec![0; u16::MAX as usize + 1];
    assert!(db.put(&large, b"v").is_err());
    assert!(
        db.write_batch(&[Put(&b"prefix"[..], &b"1"[..]), Put(b"large", &large)])
            .is_err()
    );
    db.put(b"valid", b"ok")?;
    assert!(db.get(b"prefix")?.is_none());
    db.close()?;
    drop(db);
    let db = MiniLsm::open(&dir, options())?;
    assert!(db.get(b"prefix")?.is_none());
    assert_eq!(db.get(b"valid")?.unwrap().as_ref(), b"ok");
    db.close()
}

#[test]
fn failed_rotation_cannot_publish_a_later_write_over_an_unpublished_batch() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opts = options();
    opts.target_sst_size = 1;
    let db = MiniLsm::open(&dir, opts)?;
    // Refuse creation of the next WAL after the first batch has been installed.
    fs::create_dir(dir.path().join("00001.wal"))?;
    assert!(db.put(b"first", b"1").is_err());
    fs::remove_dir(dir.path().join("00001.wal"))?;
    assert!(db.put(b"second", b"2").is_err());
    assert!(db.get(b"first")?.is_none());
    assert!(db.get(b"second")?.is_none());
    db.close()
}

#[test]
fn close_preserves_acknowledged_writes_during_rotation() -> Result<()> {
    const WRITERS: u8 = 20;
    let dir = tempfile::tempdir()?;
    let mut opts = options();
    opts.target_sst_size = 512;
    let db = MiniLsm::open(&dir, opts.clone())?;
    let start = Barrier::new(WRITERS as usize + 1);
    let counts = thread::scope(|scope| {
        let mut workers = Vec::new();
        for id in 0..WRITERS {
            let (db, start) = (&db, &start);
            workers.push(scope.spawn(move || {
                // Enough successful writes to rotate at least once before racing close.
                for seq in 0..100u8 {
                    if seq == 4 {
                        start.wait();
                    }
                    if let Err(err) = db.put(&[id, seq], &[seq]) {
                        assert!(seq >= 4 && err.to_string().contains("closed"), "{err}");
                        return seq;
                    }
                }
                100
            }));
        }
        start.wait();
        db.close().unwrap();
        workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>()
    });
    drop(db);
    let db = MiniLsm::open(&dir, opts)?;
    for (id, count) in counts.into_iter().enumerate() {
        for seq in 0..100u8 {
            let actual = db.get(&[id as u8, seq])?;
            assert_eq!(actual.as_deref(), (seq < count).then_some([seq].as_slice()));
        }
    }
    db.close()
}
