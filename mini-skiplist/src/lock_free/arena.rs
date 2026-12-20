//! Append-only byte blocks. The cursor reserves bytes, not visibility:
//! the map publishes initialized records through its links and value slots.
use super::{AtomicPtr, AtomicUsize};
use std::{
    alloc::{Layout, alloc, dealloc, handle_alloc_error},
    marker::PhantomData,
    ptr::{self, NonNull},
    sync::atomic::Ordering::{AcqRel, Acquire, Relaxed},
};

/// # Safety
/// The layout must cover Self, have a fixed alignment across all records of
/// this type and a positive size padded to that alignment. It must be stable
/// until drop, since destruction walks records by size. Any trailing bytes
/// must require no drop.
pub(super) unsafe trait Record {
    fn layout(&self) -> Layout;
}

// The arena pointer is cast directly to *mut V. repr(C) puts V at offset
// zero, and align(2) keeps its address distinct from the inline sentinel (1).
#[repr(C, align(2))]
pub(super) struct Value<V>(pub(super) V);

// SAFETY: Aligned storage uses Self's layout with at least one aligned slot
// even for zero-sized values, so each insertion has a distinct even address.
unsafe impl<V> Record for Value<V> {
    fn layout(&self) -> Layout {
        let align = align_of::<Self>();
        Layout::from_size_align(size_of::<Self>().max(align), align).unwrap()
    }
}

struct Block {
    older: *mut Block,
    used: AtomicUsize,
    data: NonNull<u8>,
    layout: Layout,
}

impl Block {
    fn new(older: *mut Block, first: Layout) -> Self {
        let layout = Layout::from_size_align(4096.max(first.size()), first.align()).unwrap();
        // SAFETY: The block has nonzero size and is freed with this exact layout.
        let data =
            NonNull::new(unsafe { alloc(layout) }).unwrap_or_else(|| handle_alloc_error(layout));
        Self {
            older,
            used: AtomicUsize::new(first.size()),
            data,
            layout,
        }
    }
}

impl Drop for Block {
    fn drop(&mut self) {
        // SAFETY: The block uniquely owns the allocation from Block::new.
        unsafe { dealloc(self.data.as_ptr(), self.layout) };
    }
}

// Shards allocate their first block lazily. A thread keeps only an index,
// never a pointer into a map. Collisions still use the same CAS allocator.
pub(super) const SHARDS: usize = 8;

#[cfg(not(all(test, loom)))]
pub(super) fn shard_index() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static INDEX: usize = NEXT.fetch_add(1, Relaxed) % SHARDS;
    }
    INDEX.with(|&i| i)
}

// Model the contentious case where all writers share one cursor.
#[cfg(all(test, loom))]
pub(super) fn shard_index() -> usize {
    0
}

pub(super) struct ShardedArena<T: Record>([Arena<T>; SHARDS]);

impl<T: Record> ShardedArena<T> {
    pub(super) fn new() -> Self {
        Self(std::array::from_fn(|_| Arena::new()))
    }

    pub(super) fn alloc(&self, value: T) -> *mut T {
        self.0[shard_index()].alloc(value)
    }
}

struct Arena<T: Record> {
    current: AtomicPtr<Block>,
    owned: PhantomData<T>,
}

// SAFETY: Each reservation has one writer. Publication is handled by the
// map, and shared insertion transfers ownership to the arena.
unsafe impl<T: Record + Send + Sync> Sync for Arena<T> {}

impl<T: Record> Arena<T> {
    fn new() -> Self {
        Self {
            current: AtomicPtr::new(ptr::null_mut()),
            owned: PhantomData,
        }
    }

    fn alloc(&self, value: T) -> *mut T {
        let layout = value.layout();
        let dest = loop {
            let head = self.current.load(Acquire);
            // SAFETY: Published blocks stay live until exclusive destruction.
            if let Some(block) = unsafe { head.as_ref() } {
                let start = block.used.load(Relaxed);
                if layout.size() <= block.layout.size() - start {
                    if block
                        .used
                        .compare_exchange_weak(start, start + layout.size(), Relaxed, Relaxed)
                        .is_err()
                    {
                        continue;
                    }
                    // SAFETY: All strides are padded to the block alignment.
                    // The CAS reserved this in-bounds range exclusively.
                    break unsafe { block.data.as_ptr().add(start) };
                }
            }

            // Reserve our own record before making the remaining space available.
            let block = Block::new(head, layout);
            let data = block.data.as_ptr();
            let block = Box::into_raw(Box::new(block));
            if self
                .current
                .compare_exchange(head, block, AcqRel, Acquire)
                .is_ok()
            {
                break data;
            }
            // SAFETY: A losing block was never published or initialized.
            unsafe { drop(Box::from_raw(block)) };
        };
        let raw = dest.cast::<T>();
        // SAFETY: The reservation covers T. No fallible work intervenes
        // between reservation and writing the header used by the drop walk.
        unsafe { raw.write(value) };
        raw
    }
}

impl<T: Record> Drop for Arena<T> {
    fn drop(&mut self) {
        // Resume at the next record if a key or value destructor panics.
        struct Drain<T: Record> {
            head: *mut Block,
            offset: usize,
            owned: PhantomData<T>,
        }
        impl<T: Record> Drain<T> {
            fn finish(&mut self) {
                // SAFETY: Exclusive destruction owns all blocks and every
                // reservation has an initialized header, even failed inserts.
                while let Some(block) = unsafe { self.head.as_ref() } {
                    if std::mem::needs_drop::<T>() && self.offset < block.used.load(Relaxed) {
                        // SAFETY: Starting at zero, Record::layout advances
                        // exactly to the following initialized header.
                        unsafe {
                            let record = block.data.as_ptr().add(self.offset).cast::<T>();
                            self.offset += (*record).layout().size();
                            ptr::drop_in_place(record);
                        }
                        continue;
                    }
                    // SAFETY: All owned records are drained. Reclaim this Box once.
                    let done = unsafe { Box::from_raw(self.head) };
                    self.head = done.older;
                    self.offset = 0;
                }
            }
        }
        impl<T: Record> Drop for Drain<T> {
            fn drop(&mut self) {
                self.finish();
            }
        }
        Drain::<T> {
            head: self.current.load(Acquire),
            offset: 0,
            owned: PhantomData,
        }
        .finish();
    }
}
