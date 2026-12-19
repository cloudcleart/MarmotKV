//! The list owns every live node through level zero. Each higher level is a
//! subsequence. Internal pointers must come from this list and remain linked
//! until all accesses finish. No pointer is exposed through the public API.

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

    pub(super) fn links_mut(&mut self, ptr: Ptr<K, V>) -> &mut [Link<K, V>] {
        let height = self.node(ptr).height;
        // SAFETY: The exclusive list borrow excludes all other accesses.
        unsafe { slice::from_raw_parts_mut(Node::tail(ptr), height) }
    }

    pub(super) fn replace_value(&mut self, mut ptr: Ptr<K, V>, value: V) -> V {
        // SAFETY: ptr is the matching live node under an exclusive list borrow.
        unsafe { mem::replace(&mut ptr.as_mut().value, value) }
    }

    pub(super) fn allocate_node(&mut self, key: K, value: V, height: usize) -> Ptr<K, V> {
        assert!((1..=MAX_HEIGHT).contains(&height));
        let (layout, _) = Node::<K, V>::layout(height);
        let ptr = self.arena.alloc(layout).cast::<Node<K, V>>();
        // SAFETY: This fresh allocation fits both the aligned header and
        // the disjoint tail. Initialize every slot before publishing the node.
        unsafe {
            ptr.as_ptr().write(Node { key, value, height });
            for level in 0..height {
                Node::tail(ptr).add(level).write(None);
            }
        }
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

// SAFETY: Pointers are confined to owned, address-stable blocks. Mutation
// requires &mut self, and shared access only yields shared K/V references.
unsafe impl<K: Send, V: Send> Send for SkipList<K, V> {}
unsafe impl<K: Sync, V: Sync> Sync for SkipList<K, V> {}
// SAFETY: A cursor keeps its list shared-borrowed and only reads live nodes.
unsafe impl<K: Sync, V: Sync> Send for SkipListIterator<'_, K, V> {}
unsafe impl<K: Sync, V: Sync> Sync for SkipListIterator<'_, K, V> {}
