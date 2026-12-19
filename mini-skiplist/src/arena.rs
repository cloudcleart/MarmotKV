//! Single-writer bump allocation for skip list storage.

use std::alloc::Layout;
use std::ptr::NonNull;

const BLOCK_SIZE: usize = 4096;

/// Owns blocks of uninitialized storage. Allocations stay at stable addresses
/// until the arena is dropped, even if the arena itself moves.
///
/// This is a byte allocator. The caller is responsible for initializing objects
/// and running their destructors before the blocks are released.
#[derive(Default)]
pub struct Arena {
    // Never push bytes into a block or resize it. Only its spare capacity is
    // used. Moving the Vec headers leaves their heap allocations in place.
    current: Vec<u8>,
    offset: usize,
    retired: Vec<Vec<u8>>,
    reserved: usize,
}

impl Arena {
    /// Create an empty arena. The first allocation acquires the first block.
    pub fn new() -> Self {
        Self::default()
    }

    /// Total capacity of all backing blocks, including padding and unused space.
    /// Excludes the vector of block headers and allocator metadata.
    pub fn memory_usage(&self) -> usize {
        self.reserved
    }

    /// Reserve a distinct, aligned region of uninitialized memory.
    /// The pointer must not be freed individually or accessed after arena drop.
    ///
    /// # Panics
    /// Panics for a zero-sized layout.
    pub fn alloc(&mut self, layout: Layout) -> NonNull<u8> {
        assert!(layout.size() > 0, "arena requires a non-empty layout");
        if let Some(ptr) = Self::try_alloc(&mut self.current, &mut self.offset, layout) {
            return ptr;
        }

        // Layout guarantees that size rounded up to alignment fits in isize.
        // Reserve enough space even for the worst possible base address.
        let required = layout.size() + layout.align() - 1;
        let mut block = Vec::with_capacity(required.max(BLOCK_SIZE));
        let mut offset = 0;
        let ptr = Self::try_alloc(&mut block, &mut offset, layout)
            .expect("new block includes sufficient alignment slack");
        self.reserved += block.capacity();

        if required > BLOCK_SIZE {
            // A dedicated allocation leaves the current bump cursor untouched.
            self.retired.push(block);
        } else {
            if self.current.capacity() != 0 {
                self.retired.push(std::mem::take(&mut self.current));
            }
            self.current = block;
            self.offset = offset;
        }
        ptr
    }

    fn try_alloc(block: &mut Vec<u8>, offset: &mut usize, layout: Layout) -> Option<NonNull<u8>> {
        let remaining = block.capacity() - *offset;
        if layout.size() > remaining {
            return None;
        }
        // Align the actual address, since Vec<u8> only promises byte alignment.
        let cursor = block.as_mut_ptr().wrapping_add(*offset);
        let padding = cursor.align_offset(layout.align());
        if padding > remaining - layout.size() {
            return None;
        }
        *offset += padding + layout.size();
        NonNull::new(cursor.wrapping_add(padding))
    }
}
