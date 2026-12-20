//! Count requested heap bytes during map construction. With multiple writers,
//! allocation calls include thread startup, but live bytes are sampled after join.
//! Keep instrumentation out of both the library and the timing executable.
mod common;

use mini_skiplist::{LockFreeSkipList, SkipList};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

struct CountingAllocator;
#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
static CALLS: AtomicUsize = AtomicUsize::new(0);

// SAFETY: All requests are forwarded unchanged to System. Counters never
// allocate, dereference pointers, or change the allocator's return values.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: The caller supplies a valid allocation layout.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            let previous = LIVE.fetch_add(layout.size(), Relaxed);
            PEAK.fetch_max(previous + layout.size(), Relaxed);
            CALLS.fetch_add(1, Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: The pointer and matching layout came from System.
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size(), Relaxed);
    }

    unsafe fn realloc(&self, ptr: *mut u8, old: Layout, size: usize) -> *mut u8 {
        // SAFETY: Forward the caller's valid reallocation request.
        let new = unsafe { System.realloc(ptr, old, size) };
        if !new.is_null() {
            let previous = LIVE.fetch_add(size.wrapping_sub(old.size()), Relaxed);
            PEAK.fetch_max(previous - old.size() + size, Relaxed);
            CALLS.fetch_add(1, Relaxed);
        }
        new
    }
}

fn main() {
    let lock_free = std::env::args().any(|arg| arg == "--lock-free");
    let writers = std::env::args()
        .find_map(|arg| {
            arg.strip_prefix("--writers=")
                .map(|s| s.parse::<usize>().expect("invalid writer count"))
        })
        .unwrap_or(1);
    assert!(
        writers == 1 || (lock_free && writers > 1),
        "multiple writers require --lock-free"
    );
    if std::env::args().any(|arg| arg == "--compact") {
        assert!(lock_free, "--compact requires --lock-free");
        return measure_compaction(writers);
    }
    println!("n,run,live_bytes,allocation_calls");
    for n in common::SIZES {
        let keys = common::keys(n, 42);
        for run in 0..=common::RUNS {
            let before = LIVE.load(Relaxed);
            let calls = CALLS.load(Relaxed);
            let (bytes, allocations) = if lock_free {
                let list = LockFreeSkipList::new();
                let insert = |chunk: &[u64]| {
                    for &key in chunk {
                        list.insert(key, key + 1);
                    }
                };
                if writers == 1 {
                    insert(&keys);
                } else {
                    std::thread::scope(|scope| {
                        for chunk in keys.chunks(n.div_ceil(writers)) {
                            scope.spawn(move || insert(chunk));
                        }
                    });
                }
                assert_eq!(list.len(), n);
                (LIVE.load(Relaxed) - before, CALLS.load(Relaxed) - calls)
            } else {
                let mut list = SkipList::new();
                for &key in &keys {
                    list.insert(key, key + 1);
                }
                assert_eq!(list.len(), n);
                (LIVE.load(Relaxed) - before, CALLS.load(Relaxed) - calls)
            };
            // The first run can initialize persistent thread-local RNG state.
            if run > 0 {
                assert_eq!(LIVE.load(Relaxed), before);
                println!("{n},{run},{bytes},{allocations}");
            }
        }
    }
}

fn measure_compaction(writers: usize) {
    let n = if cfg!(debug_assertions) {
        1000
    } else {
        100_000
    };
    let keys = common::keys(n, 42);
    println!("workload,run,before_bytes,peak_bytes,after_bytes,compact_ns");
    for workload in ["overwrite", "reinsert", "delete"] {
        for run in 0..=common::RUNS {
            let base = LIVE.load(Relaxed);
            let mut list = LockFreeSkipList::new();
            std::thread::scope(|scope| {
                let list = &list;
                for chunk in keys.chunks(n.div_ceil(writers)) {
                    scope.spawn(move || {
                        for &key in chunk {
                            list.insert(key, key);
                        }
                        if workload == "delete" {
                            for key in chunk {
                                list.remove(key);
                            }
                            return;
                        }
                        for version in 1..=10 {
                            for &key in chunk {
                                if workload == "reinsert" {
                                    list.remove(&key);
                                }
                                list.insert(key, key + version);
                            }
                        }
                    });
                }
            });
            let before = LIVE.load(Relaxed);
            PEAK.store(before, Relaxed);
            let start = std::time::Instant::now();
            list.compact();
            let elapsed = start.elapsed().as_nanos();
            let after = LIVE.load(Relaxed);
            let peak = PEAK.load(Relaxed);
            if workload == "delete" {
                assert!(list.is_empty());
            } else {
                assert_eq!(list.len(), n);
                assert!(
                    list.iter()
                        .map(|(&k, &v)| (k, v))
                        .eq((0..n as u64).map(|k| (k, k + 10)))
                );
            }
            drop(list);
            if run > 0 {
                assert_eq!(LIVE.load(Relaxed), base);
                assert!(after < before);
                println!(
                    "{workload},{run},{},{},{},{elapsed}",
                    before - base,
                    peak - base,
                    after - base
                );
            }
        }
    }
}
