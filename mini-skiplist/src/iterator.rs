use std::ops::{Bound::*, RangeBounds};

use crate::{Link, SkipList};

/// A borrowed cursor. The current entry is the one that next() will return.
///
/// Moving a borrowed cursor to another thread requires shared access to its entries.
/// ```compile_fail,E0277
/// fn require_send<T: Send>() {}
/// require_send::<mini_skiplist::SkipListIterator<'static, u32, std::cell::Cell<u32>>>();
/// ```
pub struct SkipListIterator<'a, K, V> {
    list: &'a SkipList<K, V>,
    current: Link<K, V>,
}

impl<'a, K, V> SkipListIterator<'a, K, V> {
    pub(super) fn new(list: &'a SkipList<K, V>) -> Self {
        Self {
            list,
            current: list.head[0],
        }
    }

    /// Restart from the smallest key, even after exhaustion.
    pub fn seek_to_first(&mut self) {
        self.current = self.list.head[0];
    }

    pub fn is_valid(&self) -> bool {
        self.current.is_some()
    }

    /// Peek at the current key without advancing.
    pub fn key(&self) -> Option<&'a K> {
        Some(&self.list.node(self.current?).key)
    }

    /// Peek at the current value without advancing.
    pub fn value(&self) -> Option<&'a V> {
        Some(&self.list.node(self.current?).value)
    }
}

impl<K: Ord, V> SkipListIterator<'_, K, V> {
    /// Seek to the first key >= target, or exhaust the iterator if none exists.
    pub fn seek_to_key(&mut self, target: &K) {
        self.current = self.list.lower_bound(target);
    }
}

impl<'a, K, V> Iterator for SkipListIterator<'a, K, V> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        let ptr = self.current?;
        let node = self.list.node(ptr);
        self.current = self.list.links(ptr)[0];
        Some((&node.key, &node.value))
    }
}

pub(crate) fn check_bounds<K: Ord>(bounds: &impl RangeBounds<K>) {
    match (bounds.start_bound(), bounds.end_bound()) {
        (Excluded(a), Excluded(b)) if a == b => panic!("both bounds exclude the same key"),
        (Included(a) | Excluded(a), Included(b) | Excluded(b)) if a > b => {
            panic!("range start exceeds end")
        }
        _ => {}
    }
}

/// An ascending scan that owns its bounds and borrows the entries.
pub struct RangeIterator<'a, K, V, R> {
    iter: SkipListIterator<'a, K, V>,
    bounds: R,
}

impl<'a, K: Ord, V, R: RangeBounds<K>> RangeIterator<'a, K, V, R> {
    pub(super) fn scan_range(list: &'a SkipList<K, V>, bounds: R) -> Self {
        check_bounds(&bounds);
        let mut iter = list.iter();
        match bounds.start_bound() {
            Unbounded => {}
            Included(start) => iter.seek_to_key(start),
            Excluded(start) => {
                iter.seek_to_key(start);
                // A missing start key already positions us on its successor.
                if iter.key() == Some(start) {
                    iter.next();
                }
            }
        }
        Self { iter, bounds }
    }
}

impl<'a, K: Ord, V, R: RangeBounds<K>> Iterator for RangeIterator<'a, K, V, R> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        let key = self.iter.key()?;
        match self.bounds.end_bound() {
            Included(end) if key > end => None,
            Excluded(end) if key >= end => None,
            _ => self.iter.next(),
        }
    }
}
