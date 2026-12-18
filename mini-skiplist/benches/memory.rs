//! Count requested heap bytes in this single-threaded benchmark only.
//! Keep instrumentation out of both the library and the timing executable.
mod common;

use mini_skiplist::SkipList;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

struct CountingAllocator;
#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static CALLS: AtomicUsize = AtomicUsize::new(0);

// SAFETY: All requests are forwarded unchanged to System. Counters never
// allocate, dereference pointers, or change the allocator's return values.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: The caller supplies a valid allocation layout.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            LIVE.fetch_add(layout.size(), Relaxed);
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
            LIVE.fetch_add(size, Relaxed);
            LIVE.fetch_sub(old.size(), Relaxed);
            CALLS.fetch_add(1, Relaxed);
        }
        new
    }
}

fn main() {
    println!("n,run,live_bytes,allocation_calls");
    for n in common::SIZES {
        let keys = common::keys(n, 42);
        for run in 0..=common::RUNS {
            let before = LIVE.load(Relaxed);
            let calls = CALLS.load(Relaxed);
            let mut list = SkipList::new();
            for &key in &keys {
                list.insert(key, key + 1);
            }
            assert_eq!(list.len(), n);
            let bytes = LIVE.load(Relaxed) - before;
            let allocations = CALLS.load(Relaxed) - calls;
            drop(list);
            // The first run can initialize persistent thread-local RNG state.
            if run > 0 {
                assert_eq!(LIVE.load(Relaxed), before);
                println!("{n},{run},{bytes},{allocations}");
            }
        }
    }
}
