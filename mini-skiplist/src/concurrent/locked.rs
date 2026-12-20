//! Read/write lock baseline for comparison with the single-writer list.
use crate::SkipList;
use std::sync::{RwLock, RwLockReadGuard};

/// Readers can share a guard. Holding it during a scan blocks writers.
pub struct RwLockSkipList<K, V>(RwLock<SkipList<K, V>>);

impl<K, V> Default for RwLockSkipList<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> RwLockSkipList<K, V> {
    pub fn new() -> Self {
        Self(RwLock::new(SkipList::new()))
    }

    /// Keep this guard alive for borrowed lookups, iteration and range scans.
    pub fn read(&self) -> RwLockReadGuard<'_, SkipList<K, V>> {
        self.0.read().expect("skip list writer panicked")
    }

    pub fn len(&self) -> usize {
        self.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.read().is_empty()
    }
}

impl<K: Ord, V> RwLockSkipList<K, V> {
    pub fn insert(&self, key: K, value: V) -> Option<V> {
        self.0
            .write()
            .expect("skip list writer panicked")
            .insert(key, value)
    }

    /// Return an owned copy so the read lock can be released immediately.
    pub fn get(&self, key: &K) -> Option<V>
    where
        V: Clone,
    {
        self.read().get(key).cloned()
    }
}
