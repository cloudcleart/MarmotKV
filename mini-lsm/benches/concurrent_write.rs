//! Fixed total work through MiniLsm::put or write_batch (--batches). See benchmark/CONCURRENT_WRITE.md.
use std::ops::Bound::Unbounded;
use std::sync::Barrier;
use std::thread;
use std::time::Instant;

use anyhow::Result;
use mini_lsm::{CompactionOptions, LsmStorageOptions, MiniLsm, StorageIterator, WriteBatchRecord};

const OPS: usize = 100_000;
type Entry = ([u8; 8], [u8; 8]);

struct Sample {
    call_ns: u64,
}

fn measure<T: Sync>(
    entries: &[T],
    writers: usize,
    write: impl Fn(&T) + Sync,
) -> (f64, Vec<Sample>) {
    let write = &write;
    let start = Barrier::new(writers);
    let runs = thread::scope(|scope| {
        let workers: Vec<_> = (0..writers)
            .map(|id| {
                let chunk =
                    &entries[id * entries.len() / writers..(id + 1) * entries.len() / writers];
                let start = &start;
                scope.spawn(move || {
                    let mut samples = Vec::with_capacity(chunk.len());
                    start.wait();
                    let begin = Instant::now();
                    for entry in chunk {
                        let now = Instant::now();
                        write(entry);
                        let call_ns = now.elapsed().as_nanos() as u64;
                        samples.push(Sample { call_ns });
                    }
                    (begin, Instant::now(), samples)
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|w| w.join().unwrap())
            .collect::<Vec<_>>()
    });
    let begin = runs.iter().map(|r| r.0).min().unwrap();
    let end = runs.iter().map(|r| r.1).max().unwrap();
    let samples: Vec<_> = runs.into_iter().flat_map(|r| r.2).collect();
    assert_eq!(samples.len(), entries.len());
    (entries.len() as f64 / (end - begin).as_secs_f64(), samples)
}

fn verify(db: &MiniLsm, expected: &[Entry]) -> Result<()> {
    let mut scan = db.scan(Unbounded, Unbounded)?;
    for (key, value) in expected {
        assert!(scan.is_valid());
        assert_eq!(scan.key(), key);
        assert_eq!(scan.value(), value);
        scan.next()?;
    }
    assert!(!scan.is_valid());
    Ok(())
}

fn run(
    entries: &[Entry],
    expected: &[Entry],
    overwrite: bool,
    wal: bool,
    writers: usize,
    batch: Option<usize>,
) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let options = LsmStorageOptions {
        block_size: 4096,
        target_sst_size: 16 << 20,
        num_memtable_limit: 4,
        compaction_options: CompactionOptions::NoCompaction,
        enable_wal: wal,
        serializable: false,
    };
    let db = MiniLsm::open(&dir, options.clone())?;
    if overwrite {
        for (key, _) in entries {
            db.put(key, &[0; 8])?;
        }
    }
    let (calls_per_sec, samples) = if let Some(size) = batch {
        assert_eq!(entries.len() % size, 0);
        let records: Vec<_> = entries
            .iter()
            .map(|(k, v)| WriteBatchRecord::Put(k, v))
            .collect();
        let batches: Vec<_> = records.chunks_exact(size).collect();
        measure(&batches, writers, |b| db.write_batch(b).unwrap())
    } else {
        measure(entries, writers, |(k, v)| db.put(k, v).unwrap())
    };
    let rate = calls_per_sec * batch.unwrap_or(1) as f64;
    let stats = db.storage_stats();
    assert!(stats.active_memtable_bytes > 0);
    assert_eq!(stats.imm_memtable_count, 0);
    assert_eq!(stats.total_sst_count, 0);
    verify(&db, expected)?;
    db.close()?;
    drop(db);
    let db = MiniLsm::open(&dir, options)?;
    verify(&db, expected)?;
    db.close()?;

    let mode = if cfg!(feature = "parallel-write") {
        "parallel"
    } else if cfg!(feature = "group-commit") {
        "group"
    } else {
        "direct"
    };
    let workload = if overwrite { "overwrite" } else { "insert" };
    let report = |metric: &str, field: fn(&Sample) -> u64| {
        let mut ns: Vec<_> = samples.iter().map(field).collect();
        ns.sort_unstable();
        let avg = ns.iter().sum::<u64>() as f64 / ns.len() as f64;
        let p99 = ns[(ns.len() * 99).div_ceil(100) - 1];
        println!("{mode},{workload},{wal},{writers},{OPS},{rate:.0},{metric},{avg:.2},{p99}");
    };
    let metric = match batch {
        None => "put".to_owned(),
        Some(n) => format!("batch_{n}"),
    };
    report(&metric, |s| s.call_ns);
    Ok(())
}

fn main() -> Result<()> {
    // Odd multiplication is a permutation modulo 2^64. Scatter keys without collisions.
    let entries: Vec<_> = (1..=OPS as u64)
        .map(|id| {
            (
                id.wrapping_mul(0x9e3779b97f4a7c15).to_be_bytes(),
                id.to_be_bytes(),
            )
        })
        .collect();
    let mut expected = entries.clone();
    expected.sort_unstable();
    println!("mode,workload,wal,writers,ops,ops_per_sec,metric,avg_ns,p99_ns");
    let sizes: &[Option<usize>] = if std::env::args().any(|arg| arg == "--batches") {
        &[Some(1), Some(4), Some(16)]
    } else {
        &[None]
    };
    for overwrite in [false, true] {
        for wal in [false, true] {
            for writers in [1, 2, 4, 8, 16] {
                for &batch in sizes {
                    run(&entries, &expected, overwrite, wal, writers, batch)?;
                }
            }
        }
    }
    Ok(())
}
