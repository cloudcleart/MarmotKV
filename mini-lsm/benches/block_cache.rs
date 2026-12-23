//! End-to-end SST gets with fixed block working sets. No allocator instrumentation.
use std::{sync::Barrier, thread, time::Instant};

use mini_lsm::{CompactionOptions, LsmStorageOptions, MiniLsm};

const READS: usize = 128_000;
const KEYS: u64 = 4096;

fn measure(db: &MiniLsm, name: &str, readers: usize, keys: u64) {
    // Warm up outside the timed interval. For the oversubscribed case this
    // establishes cache pressure, not a guaranteed hit rate.
    for i in 0..4096 {
        db.get(&(i % keys).to_be_bytes()).unwrap().unwrap();
    }
    let ready = Barrier::new(readers + 1);
    let start = Barrier::new(readers + 1);
    let (elapsed, mut times) = thread::scope(|scope| {
        let workers: Vec<_> = (0..readers)
            .map(|id| {
                let (ready, start) = (&ready, &start);
                scope.spawn(move || {
                    let mut samples = Vec::with_capacity(READS / readers);
                    let mut seed = 42 + id as u64;
                    ready.wait();
                    start.wait();
                    for _ in 0..READS / readers {
                        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                        let key = ((seed >> 32) % keys).to_be_bytes();
                        let now = Instant::now();
                        let value = db.get(&key).unwrap().unwrap();
                        samples.push(now.elapsed().as_nanos() as u64);
                        assert_eq!(&value[..8], &key);
                    }
                    samples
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
    assert_eq!(times.len(), READS);
    // A maintenance spike in one of 64 positions affects more than 1% of gets.
    if keys == 1 {
        let mut slots: Vec<_> = (0..64)
            .map(|i| {
                let mut slot: Vec<_> = times.iter().skip(i).step_by(64).copied().collect();
                slot.sort_unstable();
                (slot[slot.len() / 2], i)
            })
            .collect();
        slots.sort_unstable();
        println!(
            "period64 median_ns={} slowest_ns={} offset={}",
            slots[32].0, slots[63].0, slots[63].1
        );
    }
    times.sort_unstable();
    println!(
        "case={name}_{readers} reads={READS} ops/s={:.0} p50_us={:.3} p99_us={:.3} p999_us={:.3}",
        READS as f64 / elapsed.as_secs_f64(),
        times[READS / 2 - 1] as f64 / 1000.,
        times[READS * 99 / 100 - 1] as f64 / 1000.,
        times[READS * 999 / 1000 - 1] as f64 / 1000.
    );
}

fn main() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = MiniLsm::open_with_block_cache_capacity(
        &dir,
        LsmStorageOptions {
            block_size: 4096,
            target_sst_size: 32 << 20,
            num_memtable_limit: 4,
            compaction_options: CompactionOptions::NoCompaction,
            enable_wal: true,
            serializable: false,
        },
        1024,
    )?;
    // One record per block, with a distinct prefix to catch cross-block mixups.
    let mut value = [0; 4096];
    for id in 0..KEYS {
        let key = id.to_be_bytes();
        value[..8].copy_from_slice(&key);
        db.put(&key, &value)?;
    }
    db.flush_all()?;
    let stats = db.storage_stats();
    assert_eq!(
        (
            stats.active_memtable_bytes,
            stats.imm_memtable_count,
            stats.l0_sst_count
        ),
        (0, 0, 1)
    );
    measure(&db, "single", 1, 1);
    for readers in [1, 4, 8] {
        measure(&db, "hot", readers, 256);
    }
    for readers in [1, 4, 8] {
        measure(&db, "pressure", readers, KEYS);
    }
    db.close()
}
