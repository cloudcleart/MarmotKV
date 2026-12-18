//! A skip list backed by a vector of nodes. Links are indices, so growing
//! the vector never invalidates a link.
#![forbid(unsafe_code)]

use std::ops::RangeBounds;

mod iterator;
pub use iterator::{RangeIterator, SkipListIterator};

/// Levels are numbered from 0 to MAX_HEIGHT - 1.
const MAX_HEIGHT: usize = 16;
type Link = Option<usize>;

struct Node<K, V> {
    key: K,
    value: V,
    // A node of height h participates in levels 0..h.
    next: Box<[Link]>,
}

impl<K, V> Node<K, V> {
    fn new(key: K, value: V) -> Self {
        let height = height_from_bits(rand::random());
        Self {
            key,
            value,
            next: vec![None; height].into_boxed_slice(),
        }
    }
}

/// Each consecutive low zero bit promotes the node with probability 1/2.
/// Even when every bit is zero, the node fits in the head's level array.
fn height_from_bits(bits: u32) -> usize {
    (1 + bits.trailing_zeros() as usize).min(MAX_HEIGHT)
}

pub struct SkipList<K, V> {
    // The head has no key or value. Each slot points to the first node
    // on that level, or None if the level is empty.
    head: [Link; MAX_HEIGHT],
    nodes: Vec<Node<K, V>>,
}

impl<K, V> SkipList<K, V> {
    pub fn new() -> Self {
        Self {
            head: [None; MAX_HEIGHT],
            nodes: Vec::new(),
        }
    }

    /// Build a list containing one randomly sized node at index 0.
    pub fn singleton(key: K, value: V) -> Self {
        let node = Node::new(key, value);
        let mut list = Self::new();
        list.head[..node.next.len()].fill(Some(0));
        list.nodes.push(node);
        list
    }

    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// Number of occupied levels, or zero for an empty list.
    pub fn height(&self) -> usize {
        self.head.iter().take_while(|link| link.is_some()).count()
    }

    pub fn first_key_value(&self) -> Option<(&K, &V)> {
        let first = &self.nodes[self.head[0]?];
        Some((&first.key, &first.value))
    }

    /// Iterate in ascending key order, starting at the smallest key.
    pub fn iter(&self) -> SkipListIterator<'_, K, V> {
        SkipListIterator::new(self)
    }
}

impl<K: Ord, V> SkipList<K, V> {
    fn successor(&self, prev: Link, level: usize) -> Link {
        match prev {
            Some(i) => self.nodes[i].next[level],
            None => self.head[level],
        }
    }

    fn successor_mut(&mut self, prev: Link, level: usize) -> &mut Link {
        match prev {
            Some(i) => &mut self.nodes[i].next[level],
            None => &mut self.head[level],
        }
    }

    /// Record the last node strictly below the key on each level.
    /// None means the search stopped at the head on that level.
    fn find_predecessors(&self, key: &K) -> [Link; MAX_HEIGHT] {
        let mut predecessors = [None; MAX_HEIGHT];
        let mut prev = None;
        for level in (0..self.height()).rev() {
            // Every node on this level also occurs on the level below.
            while let Some(i) = self.successor(prev, level) {
                if self.nodes[i].key >= *key {
                    break;
                }
                prev = Some(i);
            }
            predecessors[level] = prev;
        }
        predecessors
    }

    /// Index of the first key greater than or equal to the target.
    fn lower_bound_index(&self, key: &K) -> Link {
        let prev = self.find_predecessors(key);
        self.successor(prev[0], 0)
    }

    /// Return the value for an exact key match.
    pub fn get(&self, key: &K) -> Option<&V> {
        let node = &self.nodes[self.lower_bound_index(key)?];
        (node.key == *key).then_some(&node.value)
    }

    /// Insert a key or replace its value in place, returning the old value.
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        let prev = self.find_predecessors(&key);
        if let Some(i) = self.successor(prev[0], 0) {
            let node = &mut self.nodes[i];
            if node.key == key {
                return Some(std::mem::replace(&mut node.value, value));
            }
        }

        let index = self.nodes.len();
        self.nodes.push(Node::new(key, value));
        // Splice the new node between each predecessor and its old successor.
        for (level, &pred) in prev.iter().take(self.nodes[index].next.len()).enumerate() {
            self.nodes[index].next[level] = self.successor_mut(pred, level).replace(index);
        }
        None
    }

    /// Unlink a key from every level and return its value, if present.
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let prev = self.find_predecessors(key);
        let index = self.successor(prev[0], 0)?;
        if self.nodes[index].key != *key {
            return None;
        }

        // swap_remove moves the last physical node into the vacated slot.
        // Finish all key comparisons before changing any links.
        let last = self.nodes.len() - 1;
        let moved_prev = (index != last).then(|| self.find_predecessors(&self.nodes[last].key));

        for (level, &pred) in prev.iter().take(self.nodes[index].next.len()).enumerate() {
            *self.successor_mut(pred, level) = self.nodes[index].next[level];
        }

        if let Some(moved_prev) = moved_prev {
            for (level, &pred) in moved_prev
                .iter()
                .take(self.nodes[last].next.len())
                .enumerate()
            {
                // If the removed node preceded the moved node, its predecessor
                // now owns the link we need to redirect.
                let pred = if pred == Some(index) {
                    prev[level]
                } else {
                    pred
                };
                *self.successor_mut(pred, level) = Some(index);
            }
        }
        Some(self.nodes.swap_remove(index).value)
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
