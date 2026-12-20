//! A skip list with arena-backed nodes and variable-length forward links.
#![deny(unsafe_code, unsafe_op_in_unsafe_fn)]
#![deny(clippy::undocumented_unsafe_blocks, clippy::missing_safety_doc)]

use std::ops::RangeBounds;

pub mod arena;
pub mod concurrent;
mod iterator;
#[allow(unsafe_code)]
mod lock_free;
#[allow(unsafe_code)]
mod node;

use arena::Arena;
pub use iterator::{RangeIterator, SkipListIterator};
pub use lock_free::{LockFreeIterator, LockFreeRangeIterator, LockFreeSkipList};
use node::Link;

const MAX_HEIGHT: usize = 16;

/// Each consecutive low zero bit promotes the node with probability 1/2.
/// Even when every bit is zero, the node fits in the head's level array.
fn height_from_bits(bits: u32) -> usize {
    (1 + bits.trailing_zeros() as usize).min(MAX_HEIGHT)
}

/// Fast thread-local xorshift64* PRNG for skip list tower heights.
/// Avoids cryptographic RNG overhead and cross-thread seed contention.
#[cfg(not(all(test, loom)))]
fn random_bits() -> u32 {
    use std::cell::Cell;
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

    static SEED: AtomicU64 = AtomicU64::new(0x9e37_79b9_7f4a_7c15);
    thread_local! {
        static STATE: Cell<u64> = Cell::new(
            SEED.fetch_add(0x9e37_79b9_7f4a_7c15, Relaxed) | 1
        );
    }
    STATE.with(|cell| {
        let mut x = cell.get();
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        cell.set(x);
        (x.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 32) as u32
    })
}

#[cfg(all(test, loom))]
fn random_bits() -> u32 {
    0
}

/// An ordered map with arena-backed nodes.
///
/// ```compile_fail,E0277
/// fn require_send<T: Send>() {}
/// require_send::<mini_skiplist::SkipList<u32, std::rc::Rc<u32>>>();
/// ```
pub struct SkipList<K, V> {
    // The head has no key or value. Each slot points to the first node
    // on that level, or None if the level is empty.
    head: [Link<K, V>; MAX_HEIGHT],
    arena: Arena,
    len: usize,
}

impl<K, V> SkipList<K, V> {
    pub fn new() -> Self {
        Self {
            head: [None; MAX_HEIGHT],
            arena: Arena::new(),
            len: 0,
        }
    }

    /// Build a list containing one randomly sized node.
    pub fn singleton(key: K, value: V) -> Self {
        let mut list = Self::new();
        list.splice(
            key,
            value,
            height_from_bits(random_bits()),
            &[None; MAX_HEIGHT],
        );
        list
    }

    /// Reserved arena bytes, including unused space and removed nodes.
    pub fn memory_usage(&self) -> usize {
        self.arena.memory_usage()
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Number of occupied levels, or zero for an empty list.
    pub fn height(&self) -> usize {
        self.head.iter().take_while(|link| link.is_some()).count()
    }

    pub fn first_key_value(&self) -> Option<(&K, &V)> {
        let first = self.node(self.head[0]?);
        Some((&first.key, &first.value))
    }

    /// Iterate in ascending key order, starting at the smallest key.
    ///
    /// The list stays borrowed while the iterator is in use.
    /// ```compile_fail,E0502
    /// let mut list = mini_skiplist::SkipList::singleton(1, 2);
    /// let mut iter = list.iter();
    /// list.remove(&1);
    /// iter.next();
    /// ```
    pub fn iter(&self) -> SkipListIterator<'_, K, V> {
        SkipListIterator::new(self)
    }

    fn successor(&self, prev: Link<K, V>, level: usize) -> Link<K, V> {
        match prev {
            Some(ptr) => self.links(ptr)[level],
            None => self.head[level],
        }
    }

    fn successor_mut(&mut self, prev: Link<K, V>, level: usize) -> &mut Link<K, V> {
        match prev {
            Some(ptr) => self.link_mut(ptr, level),
            None => &mut self.head[level],
        }
    }

    fn splice(&mut self, key: K, value: V, height: usize, prev: &[Link<K, V>; MAX_HEIGHT]) {
        // Initialize all outgoing links before publishing the first incoming one.
        let ptr = self.allocate_node(key, value, height, prev);
        for (level, &pred) in prev[..height].iter().enumerate() {
            *self.successor_mut(pred, level) = Some(ptr);
        }
        self.len += 1;
    }
}

impl<K: Ord, V> SkipList<K, V> {
    /// Record the last node strictly below the key on each level.
    /// None means the search stopped at the head on that level.
    fn find_predecessors(&self, key: &K) -> [Link<K, V>; MAX_HEIGHT] {
        let mut predecessors = [None; MAX_HEIGHT];
        let mut prev = None;
        for level in (0..self.height()).rev() {
            // Every node on this level also occurs on the level below.
            while let Some(ptr) = self.successor(prev, level) {
                if self.node(ptr).key >= *key {
                    break;
                }
                prev = Some(ptr);
            }
            predecessors[level] = prev;
        }
        predecessors
    }

    /// Pointer to the first key greater than or equal to the target.
    fn lower_bound(&self, key: &K) -> Link<K, V> {
        let prev = self.find_predecessors(key);
        self.successor(prev[0], 0)
    }

    /// Return the value for an exact key match.
    pub fn get(&self, key: &K) -> Option<&V> {
        let node = self.node(self.lower_bound(key)?);
        (node.key == *key).then_some(&node.value)
    }

    /// Insert a key or replace its value in place, returning the old value.
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        let prev = self.find_predecessors(&key);
        if let Some(ptr) = self
            .successor(prev[0], 0)
            .filter(|&p| self.node(p).key == key)
        {
            return Some(self.replace_value(ptr, value));
        }
        self.splice(key, value, height_from_bits(random_bits()), &prev);
        None
    }

    /// Unlink a key and return its value. The arena retains the raw storage
    /// until the entire list is dropped.
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let prev = self.find_predecessors(key);
        let ptr = self.successor(prev[0], 0)?;
        if self.node(ptr).key != *key {
            return None;
        }
        let height = self.links(ptr).len();
        // Even a broken or stateful Ord must never leave dangling upper links.
        for (level, &pred) in prev[..height].iter().enumerate() {
            assert_eq!(
                self.successor(pred, level),
                Some(ptr),
                "inconsistent key order"
            );
        }
        for (level, &pred) in prev[..height].iter().enumerate() {
            *self.successor_mut(pred, level) = self.links(ptr)[level];
        }
        self.len -= 1;
        let (_, value) = self.take_unlinked(ptr);
        Some(value)
    }

    /// Iterate over the entries within the given bounds.
    ///
    /// # Panics
    /// Panics if the start exceeds the end or both bounds exclude the same key.
    ///
    /// ```
    /// use mini_skiplist::SkipList;
    /// let mut list = SkipList::new();
    /// list.insert(10, "a");
    /// list.insert(20, "b");
    /// list.insert(30, "c");
    /// assert_eq!(list.scan(10..30).collect::<Vec<_>>(), [(&10, &"a"), (&20, &"b")]);
    /// ```
    pub fn scan<R: RangeBounds<K>>(&self, bounds: R) -> RangeIterator<'_, K, V, R> {
        RangeIterator::scan_range(self, bounds)
    }
}

impl<K, V> Default for SkipList<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests;
