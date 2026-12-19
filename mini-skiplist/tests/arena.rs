use mini_skiplist::arena::Arena;
use std::alloc::Layout;

fn layout(size: usize, align: usize) -> Layout {
    Layout::from_size_align(size, align).unwrap()
}

#[test]
fn lazily_allocates_and_fills_a_block_exactly() {
    let mut arena = Arena::new();
    assert_eq!(arena.memory_usage(), 0);
    let first = arena.alloc(layout(13, 1));
    let capacity = arena.memory_usage();
    assert_eq!(capacity, 4096);
    let rest = arena.alloc(layout(capacity - 13, 1));
    assert_eq!(rest.as_ptr(), first.as_ptr().wrapping_add(13));
    assert_eq!(arena.memory_usage(), capacity);
    arena.alloc(layout(1, 1));
    assert_eq!(arena.memory_usage(), 2 * capacity);
}

#[test]
fn dedicated_block_preserves_the_regular_cursor() {
    let mut arena = Arena::new();
    let first = arena.alloc(layout(13, 1));
    let big = arena.alloc(layout(10_000, 8192));
    assert!(big.as_ptr().addr() % 8192 == 0);
    let capacity = arena.memory_usage();
    assert!(capacity >= 4096 + 10_000);
    let next = arena.alloc(layout(1, 1));
    assert_eq!(next.as_ptr(), first.as_ptr().wrapping_add(13));
    assert_eq!(arena.memory_usage(), capacity);
}

#[test]
fn alignment_padding_can_force_a_fresh_block() {
    let mut arena = Arena::new();
    let base = arena.alloc(layout(1, 1));
    let capacity = arena.memory_usage();
    let end = base.as_ptr().wrapping_add(capacity);
    let tail = if end.wrapping_sub(1).addr() % 8 == 0 {
        2
    } else {
        1
    };
    arena.alloc(layout(capacity - 1 - tail, 1));
    let aligned = arena.alloc(layout(tail, 8));
    assert!(aligned.as_ptr().addr() % 8 == 0);
    assert_eq!(arena.memory_usage(), 2 * capacity);
}

#[test]
fn allocations_remain_disjoint_and_readable_across_growth() {
    let mut arena = Arena::new();
    let mut regions = Vec::new();
    for i in 0..1024 {
        let size = 1 + (i * 37 % 513);
        let align = 1 << (i % 14);
        let ptr = arena.alloc(layout(size, align)).as_ptr();
        assert!(ptr.addr() % align == 0);
        regions.push((ptr, size, i as u8));
    }
    regions.sort_unstable_by_key(|(ptr, _, _)| ptr.addr());
    for pair in regions.windows(2) {
        assert!(pair[0].0.addr() + pair[0].1 <= pair[1].0.addr());
    }
    for &(ptr, size, byte) in &regions {
        // SAFETY: Each checked region is disjoint and still owned by arena.
        unsafe { ptr.write_bytes(byte, size) };
    }
    let mut moved = arena;
    moved.alloc(layout(8192, 16));
    for (ptr, size, byte) in regions {
        // SAFETY: The bytes were initialized above and moved still owns them.
        let bytes = unsafe { std::slice::from_raw_parts(ptr, size) };
        assert!(bytes.iter().all(|&b| b == byte));
    }
}

#[test]
#[should_panic(expected = "non-empty layout")]
fn rejects_empty_allocations() {
    Arena::new().alloc(Layout::new::<()>());
}
