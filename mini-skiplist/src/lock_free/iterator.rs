#![forbid(unsafe_code)]

use super::{Link, LockFreeSkipList, Node, SeqCst};
use std::ops::{Bound, RangeBounds};

/// A borrowed cursor that pins the current entry by borrowing the whole map.
pub struct LockFreeIterator<'a, K, V> {
    list: &'a LockFreeSkipList<K, V>,
    current: Option<(&'a K, &'a V, &'a Link<K, V>)>,
}

impl<'a, K, V> LockFreeIterator<'a, K, V> {
    pub(super) fn at(list: &'a LockFreeSkipList<K, V>, mut raw: *mut Node<K, V>) -> Self {
        while let Some((node, tower)) = list.node(raw) {
            if let Some(value) = list.value(node.value.load(SeqCst)) {
                return Self {
                    list,
                    current: Some((&node.key, value, &tower[0])),
                };
            }
            raw = tower[0].load(SeqCst);
        }
        Self {
            list,
            current: None,
        }
    }

    pub fn is_valid(&self) -> bool {
        self.current.is_some()
    }
    pub fn key(&self) -> Option<&'a K> {
        Some(self.current?.0)
    }
    pub fn value(&self) -> Option<&'a V> {
        Some(self.current?.1)
    }
    pub fn seek_to_first(&mut self) {
        *self = self.list.iter();
    }
    pub fn seek_to_key(&mut self, key: &K)
    where
        K: Ord,
    {
        *self = Self::at(self.list, self.list.find(key, 0).1);
    }
}

impl<'a, K, V> Iterator for LockFreeIterator<'a, K, V> {
    type Item = (&'a K, &'a V);
    fn next(&mut self) -> Option<Self::Item> {
        let (key, value, link) = self.current?;
        *self = Self::at(self.list, link.load(SeqCst));
        Some((key, value))
    }
}

/// Bounded traversal with the same visibility rules as the unbounded cursor.
pub struct LockFreeRangeIterator<'a, K, V, R> {
    iter: LockFreeIterator<'a, K, V>,
    bounds: R,
}

impl<'a, K: Ord, V, R: RangeBounds<K>> LockFreeRangeIterator<'a, K, V, R> {
    pub(super) fn new(list: &'a LockFreeSkipList<K, V>, bounds: R) -> Self {
        crate::iterator::check_bounds(&bounds);
        let mut iter = match bounds.start_bound() {
            Bound::Unbounded => list.iter(),
            Bound::Included(k) | Bound::Excluded(k) => {
                LockFreeIterator::at(list, list.find(k, 0).1)
            }
        };
        if matches!(bounds.start_bound(), Bound::Excluded(k) if iter.key() == Some(k)) {
            iter.next();
        }
        Self { iter, bounds }
    }
}

impl<'a, K: Ord, V, R: RangeBounds<K>> Iterator for LockFreeRangeIterator<'a, K, V, R> {
    type Item = (&'a K, &'a V);
    fn next(&mut self) -> Option<Self::Item> {
        match self.bounds.end_bound() {
            Bound::Included(end) if self.iter.key()? > end => None,
            Bound::Excluded(end) if self.iter.key()? >= end => None,
            _ => self.iter.next(),
        }
    }
}
