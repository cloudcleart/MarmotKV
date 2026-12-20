//! Public engine point reads without the pre-measurement flush in YCSB.
use std::{sync::Barrier, thread, time::Instant};

use mini_lsm::{CompactionOptions, LsmStorageOptions, MiniLsm};

const KEYS: u64 = 40_000;
const READS: usize = 300_000;

fn measure(db: &MiniLsm, readers: usize) {
    let ready = Barrier::new(readers + 1);
    let start = Barrier::new(readers + 1);
    let (elapsed, mut samples) = thread::scope(|scope| {
        let workers: Vec<_> = (0..readers)
            .map(|id| {
                let (ready, start) = (&ready, &start);
                scope.spawn(move || {
                    let mut times = Vec::with_capacity(READS / readers);
                    let mut seed = 42 + id as u64;
                    ready.wait();
                    start.wait();
                    for _ in 0..READS / readers {
                        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                        let key = ((seed >> 32) % KEYS).to_be_bytes();
                        let now = Instant::now();
                        let value = db.get(&key).unwrap().unwrap();
                        times.push(now.elapsed().as_nanos() as u64);
                        assert_eq!(value.as_ref(), key);
                    }
                    times
                })
            })
            .collect();
        ready.wait();
        let begin = Instant::now();
        start.wait();
        let batches: Vec<_> = workers.into_iter().map(|w| w.join().unwrap()).collect();
        (
            begin.elapsed(),
            batches.into_iter().flatten().collect::<Vec<_>>(),
        )
    });
    assert_eq!(samples.len(), READS);
    samples.sort_unstable();
    println!(
        "readers={readers} ops/s={:.0} avg_us={:.3} p99_us={:.3}",
        READS as f64 / elapsed.as_secs_f64(),
        samples.iter().sum::<u64>() as f64 / READS as f64 / 1000.0,
        samples[READS * 99 / 100 - 1] as f64 / 1000.0
    );
}

fn main() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = MiniLsm::open(
        &dir,
        LsmStorageOptions {
            block_size: 4096,
            target_sst_size: 16 << 20,
            num_memtable_limit: 4,
            compaction_options: CompactionOptions::NoCompaction,
            enable_wal: true,
            serializable: false,
        },
    )?;
    for id in 0..KEYS {
        let key = id.to_be_bytes();
        db.put(&key, &key)?;
    }
    let stats = db.storage_stats();
    assert!(stats.active_memtable_bytes > 0);
    assert_eq!(stats.imm_memtable_count, 0);
    assert_eq!(stats.total_sst_count, 0);
    for readers in [1, 4] {
        measure(&db, readers);
    }
    db.close()
}
