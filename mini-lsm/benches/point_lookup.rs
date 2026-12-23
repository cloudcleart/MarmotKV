//! Public point reads. Count heap requests on the caller thread in a separate pass.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    time::{Duration, Instant},
};

use anyhow::Result;
use bytes::Bytes;
use mini_lsm::{CompactionOptions, LsmStorageOptions, MiniLsm, SimpleLeveledCompactionOptions};

thread_local! {
    static REQUESTS: Cell<Option<usize>> = const { Cell::new(None) };
}

struct Counter;

fn count() {
    REQUESTS.with(|n| {
        if let Some(value) = n.get() {
            n.set(Some(value + 1));
        }
    });
}

// SAFETY: forward all requests unchanged to System. The const TLS counter never allocates.
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count();
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count();
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        count();
        unsafe { System.realloc(ptr, layout, size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counter = Counter;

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

fn measure(
    name: &str,
    reads: usize,
    expected: Option<&[u8]>,
    get: impl Fn(usize) -> Result<Option<Bytes>>,
) -> Result<()> {
    let mut samples = Vec::with_capacity(reads);
    let start = Instant::now();
    for i in 0..reads {
        let now = Instant::now();
        let result = get(i)?;
        samples.push(now.elapsed().as_nanos() as u64);
        assert_eq!(result.as_deref(), expected);
    }
    let elapsed = start.elapsed();
    samples.sort_unstable();
    let percentile = |p| samples[reads * p / 100 - 1] as f64 / 1000.;
    REQUESTS.with(|n| n.set(Some(0)));
    for i in 0..1000 {
        assert_eq!(get(i)?.as_deref(), expected);
    }
    let calls = REQUESTS.with(|n| n.take().unwrap());
    println!(
        "case={name} reads={reads} ops/s={:.0} avg_us={:.3} p50_us={:.3} p95_us={:.3} p99_us={:.3} allocations={:.3}",
        reads as f64 / elapsed.as_secs_f64(),
        samples.iter().sum::<u64>() as f64 / reads as f64 / 1000.,
        percentile(50),
        percentile(95),
        percentile(99),
        calls as f64 / 1000.
    );
    Ok(())
}

fn check_layout(db: &MiniLsm, l0: usize, levels: &[(usize, usize)]) {
    let stats = db.storage_stats();
    assert_eq!(stats.active_memtable_bytes, 0);
    assert_eq!(stats.imm_memtable_count, 0);
    assert_eq!(stats.l0_sst_count, l0);
    assert_eq!(stats.level_sst_counts, levels);
    assert!(!stats.compaction_pending);
}

fn l0() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = MiniLsm::open(&dir, options())?;
    db.put(b"first", b"old")?;
    measure("mem_hit", 50000, Some(b"old"), |_| db.get(b"first"))?;
    measure("mem_miss", 50000, None, |_| db.get(b"missing"))?;
    for version in 0..8 {
        // Overlapping ranges, with a shared key in every file.
        db.put(b"a", b"left")?;
        db.put(b"z", b"right")?;
        db.put(b"shared", &[version])?;
        if version == 7 {
            db.put(b"last", b"new")?;
        }
        db.flush_all()?;
    }
    check_layout(&db, 8, &[(1, 0)]);
    measure("l0_newest", 10000, Some(b"new"), |_| db.get(b"last"))?;
    measure("l0_oldest", 10000, Some(b"old"), |_| db.get(b"first"))?;
    measure("l0_overlap", 10000, Some(&[7]), |_| db.get(b"shared"))?;
    measure("l0_miss", 10000, None, |_| db.get(b"missing"))?;
    db.close()
}

fn levels() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opts = options();
    opts.compaction_options = CompactionOptions::Simple(SimpleLeveledCompactionOptions {
        max_levels: 2,
        level0_file_num_compaction_trigger: 2,
        size_ratio_percent: 50,
    });
    let db = MiniLsm::open(&dir, opts)?;
    db.put(b"bottom", b"old")?;
    db.flush_all()?;
    db.force_full_compaction()?;
    for key in [b"a", b"z"] {
        db.put(key, b"new")?;
        db.flush_all()?;
    }
    let start = Instant::now();
    while db.storage_stats().l0_sst_count != 0 {
        anyhow::ensure!(
            start.elapsed() < Duration::from_secs(10),
            "compaction timed out"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    check_layout(&db, 0, &[(1, 1), (2, 1)]);
    measure("level1", 10000, Some(b"new"), |_| db.get(b"a"))?;
    measure("level2", 10000, Some(b"old"), |_| db.get(b"bottom"))?;
    db.close()
}

fn versions() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = MiniLsm::open(&dir, options())?;
    db.put(b"k", &[0; 256])?;
    let txn = db.new_txn()?;
    for i in 1..64 {
        db.put(b"k", &[i; 256])?;
    }
    db.flush_all()?;
    check_layout(&db, 1, &[(1, 0)]);
    measure("snapshot_64", 10000, Some(&[0; 256]), |_| txn.get(b"k"))?;
    drop(txn);
    db.close()
}

fn values(size: usize) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = MiniLsm::open_with_block_cache_capacity(&dir, options(), 4096)?;
    let value = vec![42; size];
    for i in 0..2048u32 {
        db.put(&i.to_be_bytes(), &value)?;
    }
    db.flush_all()?;
    check_layout(&db, 1, &[(1, 0)]);
    // A 4096-byte value occupies a block by itself. Visit each block once, then repeat.
    if size == 4096 {
        for name in ["first_pass", "second_pass"] {
            measure(name, 2048, Some(&value), |i| {
                db.get(&(i as u32).to_be_bytes())
            })?;
        }
    }
    measure(&format!("value_{size}"), 200_000, Some(&value), |_| {
        db.get(&512u32.to_be_bytes())
    })?;
    db.close()
}

fn main() -> Result<()> {
    l0()?;
    levels()?;
    versions()?;
    for size in [16, 256, 4096] {
        values(size)?;
    }
    Ok(())
}
