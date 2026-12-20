#![forbid(unsafe_code)]

use super::{Acquire, Link, LockFreeSkipList, Node};
use std::ops::{Bound, RangeBounds};

/// A borrowed cursor that pins the current entry by borrowing the whole map.
pub struct LockFreeIterator<'a, K, V> {
    list: &'a LockFreeSkipList<K, V>,
    current: Option<(&'a K, &'a V, &'a Link<K, V>)>,
}

impl<'a, K, V> LockFreeIterator<'a, K, V> {
    pub(super) fn at(list: &'a LockFreeSkipList<K, V>, mut raw: *mut Node<K, V>) -> Self {
        while let Some((node, tower)) = list.node(raw) {
            if let Some(value) = list.value_of(node, node.value.load(Acquire)) {
                return Self {
                    list,
                    current: Some((&node.key, value, &tower[0])),
                };
            }
            raw = tower[0].load(Acquire);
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
        *self = Self::at(self.list, link.load(Acquire));
        Some((key, value))
    }
}

enum RangeCursor<'a, K, V> {
    Start,
    Next(&'a Link<K, V>),
    Done,
}

/// Bounded traversal with the same visibility rules as the unbounded cursor.
/// Advances lazily so single-entry point scans never prefetch the successor.
pub struct LockFreeRangeIterator<'a, K, V, R> {
    list: &'a LockFreeSkipList<K, V>,
    cursor: RangeCursor<'a, K, V>,
    bounds: R,
}

impl<'a, K: Ord, V, R: RangeBounds<K>> LockFreeRangeIterator<'a, K, V, R> {
    pub(super) fn new(list: &'a LockFreeSkipList<K, V>, bounds: R) -> Self {
        crate::iterator::check_bounds(&bounds);
        Self {
            list,
            cursor: RangeCursor::Start,
            bounds,
        }
    }
}

impl<'a, K: Ord, V, R: RangeBounds<K>> Iterator for LockFreeRangeIterator<'a, K, V, R> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        let entry = match self.cursor {
            RangeCursor::Done => return None,
            RangeCursor::Start => match self.bounds.start_bound() {
                Bound::Unbounded => self.list.next_live(self.list.head[0].load(Acquire)),
                Bound::Included(k) => self.list.find_ge_live(|stored| stored.cmp(k)),
                Bound::Excluded(k) => match self.list.find_ge_live(|stored| stored.cmp(k)) {
                    Some((node, _, next)) if node.key == *k => {
                        self.list.next_live(next.load(Acquire))
                    }
                    other => other,
                },
            },
            RangeCursor::Next(link) => self.list.next_live(link.load(Acquire)),
        };

        let Some((node, value, next)) = entry else {
            self.cursor = RangeCursor::Done;
            return None;
        };

        let past_end = match self.bounds.end_bound() {
            Bound::Included(end) => node.key > *end,
            Bound::Excluded(end) => node.key >= *end,
            Bound::Unbounded => false,
        };
        if past_end {
            self.cursor = RangeCursor::Done;
            return None;
        }

        self.cursor = RangeCursor::Next(next);
        Some((&node.key, value))
    }
}
