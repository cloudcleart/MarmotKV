//! Safety invariants shared by allocation, list operations and cursors:
//!
//! * Each pointer belongs to one list. Its Arena never moves or reuses a slot.
//! * A published node has an initialized header and 1..=MAX_HEIGHT initialized
//!   links. Derive the tail from the allocation, never from a header reference.
//! * Level zero owns each live node once. Higher levels are subsequences.
//!   Searches follow live links and never keep a path across another mutation.
//! * References borrow the owner. Writes and detachment require exclusive
//!   access. Remove every incoming link before moving out the header once.
//!   The Arena releases only the backing bytes, after all entries are drained.

use std::{alloc::Layout, mem, ptr::NonNull, slice};

use crate::{MAX_HEIGHT, SkipList, iterator::SkipListIterator};

pub(super) type Ptr<K, V> = NonNull<Node<K, V>>;
pub(super) type Link<K, V> = Option<Ptr<K, V>>;

// A header is immediately followed by height aligned Link slots. Always
// derive the tail pointer from the original allocation, not a header borrow.
pub(super) struct Node<K, V> {
    pub(super) key: K,
    pub(super) value: V,
    height: usize,
}

impl<K, V> Node<K, V> {
    fn layout(height: usize) -> (Layout, usize) {
        Layout::new::<Self>()
            .extend(Layout::array::<Link<K, V>>(height).unwrap())
            .expect("node layout overflow")
    }

    fn tail(ptr: Ptr<K, V>) -> *mut Link<K, V> {
        // Offset depends only on the two alignments and header size.
        let (_, offset) = Self::layout(1);
        ptr.as_ptr().cast::<u8>().wrapping_add(offset).cast()
    }
}

impl<K, V> SkipList<K, V> {
    pub(super) fn node(&self, ptr: Ptr<K, V>) -> &Node<K, V> {
        // SAFETY: Internal callers follow live links. The borrow of the
        // owner prevents both mutation and reclamation for this lifetime.
        unsafe { ptr.as_ref() }
    }

    pub(super) fn links(&self, ptr: Ptr<K, V>) -> &[Link<K, V>] {
        let height = self.node(ptr).height;
        // SAFETY: allocate_node initialized exactly height slots at this offset.
        unsafe { slice::from_raw_parts(Node::tail(ptr), height) }
    }

    pub(super) fn link_mut(&mut self, ptr: Ptr<K, V>, level: usize) -> &mut Link<K, V> {
        let height = self.node(ptr).height;
        // SAFETY: Same layout as links. Exclusive access to the list prevents
        // any other borrow of the slots until this reference expires.
        unsafe { &mut slice::from_raw_parts_mut(Node::tail(ptr), height)[level] }
    }

    pub(super) fn replace_value(&mut self, mut ptr: Ptr<K, V>, value: V) -> V {
        // SAFETY: insert found this live node under the same exclusive borrow.
        unsafe { mem::replace(&mut ptr.as_mut().value, value) }
    }

    pub(super) fn allocate_node(
        &mut self,
        key: K,
        value: V,
        height: usize,
        prev: &[Link<K, V>; MAX_HEIGHT],
    ) -> Ptr<K, V> {
        assert!((1..=MAX_HEIGHT).contains(&height));
        let (layout, _) = Node::<K, V>::layout(height);
        let ptr = self.arena.alloc(layout).cast::<Node<K, V>>();
        for (level, &pred) in prev[..height].iter().enumerate() {
            let next = self.successor(pred, level);
            // SAFETY: The fresh allocation has height aligned, disjoint slots.
            // Each is initialized once, without reading the unwritten header.
            unsafe { Node::tail(ptr).add(level).write(next) };
        }
        // SAFETY: The layout reserves an aligned header before the initialized
        // tail. No reference or link to this allocation exists yet.
        unsafe { ptr.as_ptr().write(Node { key, value, height }) };
        ptr
    }

    pub(super) fn take_unlinked(&mut self, ptr: Ptr<K, V>) -> (K, V) {
        // SAFETY: All incoming links were removed. Move out exactly once.
        // The arena only deallocates raw bytes and never drops their contents.
        let Node { key, value, .. } = unsafe { ptr.as_ptr().read() };
        (key, value)
    }
}

impl<K, V> Drop for SkipList<K, V> {
    fn drop(&mut self) {
        if !mem::needs_drop::<Node<K, V>>() {
            return;
        }
        self.head[1..].fill(None);
        // Only level zero is needed during destruction. Advance before
        // dropping each entry so a panic guard can finish the remaining ones.
        struct Drain<'a, K, V>(&'a mut SkipList<K, V>);
        impl<K, V> Drain<'_, K, V> {
            fn finish(&mut self) {
                while let Some(ptr) = self.0.head[0] {
                    self.0.head[0] = self.0.links(ptr)[0];
                    drop(self.0.take_unlinked(ptr));
                }
            }
        }
        impl<K, V> Drop for Drain<'_, K, V> {
            fn drop(&mut self) {
                self.finish();
            }
        }
        Drain(self).finish();
    }
}

// SAFETY: Moving the owner transfers all K/V and preserves every block address.
unsafe impl<K: Send, V: Send> Send for SkipList<K, V> {}
// SAFETY: Shared list access only exposes shared K/V and cannot modify links.
unsafe impl<K: Sync, V: Sync> Sync for SkipList<K, V> {}
// SAFETY: The cursor's shared borrow keeps its list alive on the receiving thread.
unsafe impl<K: Sync, V: Sync> Send for SkipListIterator<'_, K, V> {}
// SAFETY: A shared cursor can only read its position and shared K/V references.
unsafe impl<K: Sync, V: Sync> Sync for SkipListIterator<'_, K, V> {}
