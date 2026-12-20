//! CAS-based ordered map. Level zero is authoritative. Only the inserting
//! thread builds a node's upper levels, and any traversal can help unlink it.
//! A tagged outgoing link is frozen forever. Never bypass a deleted node
//! before freezing its successor, or a concurrent insertion could be lost.

mod arena;
mod iterator;

#[cfg(all(test, loom))]
use loom::sync::atomic::{AtomicPtr, AtomicUsize};
#[cfg(not(all(test, loom)))]
use std::sync::atomic::{AtomicPtr, AtomicUsize};
use std::{ops::RangeBounds, ptr, sync::atomic::Ordering::SeqCst};

use arena::{Record, ShardedArena, Value};
pub use iterator::{LockFreeIterator, LockFreeRangeIterator};
use std::alloc::Layout;

#[cfg(not(all(test, loom)))]
const LEVELS: usize = crate::MAX_HEIGHT;
#[cfg(all(test, loom))]
const LEVELS: usize = 2;

type Link<K, V> = AtomicPtr<Node<K, V>>;
type Entry<'a, K, V> = (&'a Node<K, V>, &'a [Link<K, V>]);
type Window<'a, K, V> = (&'a Link<K, V>, *mut Node<K, V>);

// Reserve the low bit of each pointer for the outgoing-link freeze mark.
#[repr(align(2))]
struct Node<K, V> {
    key: K,
    value: AtomicPtr<V>,
    height: usize,
}

impl<K, V> Node<K, V> {
    fn storage(height: usize) -> (Layout, usize) {
        Layout::new::<Self>()
            .extend(Layout::array::<Link<K, V>>(height).unwrap())
            .unwrap()
    }

    fn tower(raw: *mut Self) -> *mut Link<K, V> {
        // The array offset depends on alignment alone, independent of height.
        raw.cast::<u8>().wrapping_add(Self::storage(1).1).cast()
    }
}

// SAFETY: Height is immutable. Only the number of trailing atomic pointers
// varies, and these have no destructor.
unsafe impl<K, V> Record for Node<K, V> {
    fn layout(&self) -> Layout {
        Self::storage(self.height).0.pad_to_align()
    }
}

fn frozen<T>(p: *mut T) -> bool {
    p.addr() & 1 != 0
}
fn untag<T>(p: *mut T) -> *mut T {
    p.map_addr(|addr| addr & !1)
}

fn freeze<T>(link: &AtomicPtr<T>) -> *mut T {
    let mut next = link.load(SeqCst);
    while !frozen(next) {
        let marked = next.map_addr(|addr| addr | 1);
        match link.compare_exchange(next, marked, SeqCst, SeqCst) {
            Ok(_) => return next,
            Err(actual) => next = actual,
        }
    }
    untag(next)
}

// Keep the write-heavy length counter off the head links' cache lines.
#[repr(align(128))]
struct Count(AtomicUsize);

/// A multi-writer skip list with lock-free link and value updates.
///
/// Shared writes keep previous references valid. Removed nodes and overwritten
/// values are retained until [`compact`](Self::compact), [`clear`](Self::clear)
/// or drop. Allocation and user-provided comparisons can themselves block.
///
/// ```
/// use mini_skiplist::LockFreeSkipList;
/// let list = LockFreeSkipList::new();
/// assert_eq!(list.insert(3, "old"), None);
/// let saved = list.get(&3).unwrap();
/// assert_eq!(list.insert(3, "new"), Some(&"old"));
/// assert_eq!(list.remove(&3), Some(&"new"));
/// assert_eq!(*saved, "old");
/// assert!(list.is_empty());
/// ```
pub struct LockFreeSkipList<K, V> {
    head: [Link<K, V>; LEVELS],
    nodes: ShardedArena<Node<K, V>>,
    values: ShardedArena<Value<V>>,
    len: Count,
    last_update: [Link<K, V>; arena::SHARDS],
}

impl<K, V> Default for LockFreeSkipList<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> LockFreeSkipList<K, V> {
    pub fn new() -> Self {
        Self {
            head: std::array::from_fn(|_| AtomicPtr::new(ptr::null_mut())),
            nodes: ShardedArena::new(),
            values: ShardedArena::new(),
            len: Count(AtomicUsize::new(0)),
            last_update: std::array::from_fn(|_| AtomicPtr::new(ptr::null_mut())),
        }
    }

    /// Exact after writers finish. During updates the counter may lag the
    /// links, including a removal overtaking its insertion's increment.
    pub fn len(&self) -> usize {
        (self.len.0.load(SeqCst) as isize).max(0) as usize
    }

    pub fn is_empty(&self) -> bool {
        let head = &self.head[0];
        loop {
            let raw = head.load(SeqCst);
            let Some((node, tower)) = self.node(raw) else {
                return true;
            };
            if !node.value.load(SeqCst).is_null() {
                return false;
            }
            let next = freeze(&tower[0]);
            let _ = head.compare_exchange(raw, next, SeqCst, SeqCst);
        }
    }

    fn allocate_node(&self, key: K, value: *mut V, height: usize) -> *mut Node<K, V> {
        let raw = self.nodes.alloc(Node {
            key,
            value: AtomicPtr::new(value),
            height,
        });
        let tower = Node::tower(raw);
        for level in 0..height {
            // SAFETY: The reservation includes exactly height trailing links.
            // Only this writer can access them before the level-zero CAS.
            unsafe { tower.add(level).write(AtomicPtr::new(ptr::null_mut())) };
        }
        raw
    }

    fn node(&self, raw: *mut Node<K, V>) -> Option<Entry<'_, K, V>> {
        let raw = untag(raw);
        // SAFETY: Published links point to fully initialized, retained records.
        // Derive both references from the original allocation pointer.
        unsafe {
            let node = raw.as_ref()?;
            let tower = std::slice::from_raw_parts(Node::tower(raw), node.height);
            Some((node, tower))
        }
    }

    fn value(&self, raw: *mut V) -> Option<&V> {
        // SAFETY: Non-null values are published once initialized, never
        // modified, and retained for the entire lifetime of the list.
        unsafe { raw.as_ref() }
    }

    /// Weakly consistent, ascending traversal. Concurrent changes ahead of
    /// the cursor may be observed. No snapshot is taken.
    pub fn iter(&self) -> LockFreeIterator<'_, K, V> {
        LockFreeIterator::at(self, self.head[0].load(SeqCst))
    }

    /// Release all records and arena blocks, including retired versions.
    /// The empty map is installed before running user destructors.
    pub fn clear(&mut self) {
        drop(std::mem::take(self));
    }
}

impl<K: Clone, V: Clone> LockFreeSkipList<K, V> {
    /// Rebuild only live entries in fresh arena blocks and release all old
    /// blocks. Run between batches, after readers and writers have finished.
    /// Requires temporary space for the live entries. A panic during cloning
    /// leaves the original map in place.
    ///
    /// ```
    /// use mini_skiplist::LockFreeSkipList;
    /// let mut list = LockFreeSkipList::new();
    /// list.insert(1, "old");
    /// list.insert(1, "new");
    /// list.compact();
    /// assert_eq!(list.get(&1), Some(&"new"));
    /// ```
    ///
    /// ```compile_fail,E0502
    /// use mini_skiplist::LockFreeSkipList;
    /// let mut list = LockFreeSkipList::new();
    /// list.insert(1, 2);
    /// let saved = list.get(&1).unwrap();
    /// list.compact();
    /// assert_eq!(*saved, 2);
    /// ```
    pub fn compact(&mut self) {
        use std::sync::atomic::Ordering::Relaxed;

        let fresh = Self::new();
        let mut tails = fresh.head.each_ref();
        let mut count = 0;
        let mut raw = self.head[0].load(Relaxed);
        while let Some((node, tower)) = self.node(raw) {
            raw = tower[0].load(Relaxed);
            let Some(value) = self.value(node.value.load(Relaxed)) else {
                continue;
            };
            // Level zero is already sorted. Append at each original level
            // without comparisons, random heights or repeated searches.
            let value = fresh.values.alloc(Value(value.clone())).cast::<V>();
            let copy = fresh.allocate_node(node.key.clone(), value, node.height);
            let (_, links) = fresh.node(copy).unwrap();
            for (tail, link) in tails.iter_mut().zip(links) {
                tail.store(copy, Relaxed);
                *tail = link;
            }
            count += 1;
        }
        fresh.len.0.store(count, Relaxed);
        // Replace the head, arenas and cached hints together before any
        // destructor can panic. No old pointer escapes the exclusive borrow.
        drop(std::mem::replace(self, fresh));
    }
}

impl<K: Ord, V> LockFreeSkipList<K, V> {
    // Find an incoming slot and its observed successor. A CAS validates both
    // the successor and that the predecessor has not been frozen meanwhile.
    fn find(&self, key: &K, bottom: usize) -> Window<'_, K, V> {
        self.search(key, bottom, &mut [], false).0
    }

    // Inserts record upper-level gaps during the same descent. Exact lookups
    // can stop at any live match. Cleanup and scans need the requested level.
    #[inline]
    fn search<'a>(
        &'a self,
        key: &K,
        bottom: usize,
        path: &mut [Option<Window<'a, K, V>>],
        stop_on_match: bool,
    ) -> (Window<'a, K, V>, Option<&'a Node<K, V>>) {
        'retry: loop {
            let mut links = &self.head[..];
            for level in (bottom..LEVELS).rev() {
                loop {
                    let slot = &links[level];
                    let raw = slot.load(SeqCst);
                    if frozen(raw) {
                        continue 'retry;
                    }
                    if let Some((node, tower)) = self.node(raw) {
                        if node.value.load(SeqCst).is_null() {
                            let next = freeze(&tower[level]);
                            // A failed CAS means another writer changed this
                            // slot. Reload it before advancing or descending.
                            let _ = slot.compare_exchange(raw, next, SeqCst, SeqCst);
                            continue;
                        }
                        if node.key < *key {
                            links = tower;
                            continue;
                        }
                        // Upper links are published only after the base CAS.
                        // Never cache a gap in front of an equal key.
                        if stop_on_match && node.key == *key {
                            return ((slot, raw), Some(node));
                        }
                    }
                    if level == bottom {
                        return ((slot, raw), None);
                    }
                    if let Some(entry) = path.get_mut(level) {
                        *entry = Some((slot, raw));
                    }
                    break;
                }
            }
            unreachable!("the requested level belongs to the tower");
        }
    }

    fn exact(&self, key: &K) -> Option<&Node<K, V>> {
        self.search(key, 0, &mut [], true).1
    }

    pub fn get(&self, key: &K) -> Option<&V> {
        self.value(self.exact(key)?.value.load(SeqCst))
    }

    // Never change a null value back to live. Reinsertion always gets a
    // fresh tower, so deletion and replacement race on one atomic word.
    fn replace_or_gap<'a>(
        &'a self,
        key: &K,
        value: *mut V,
        path: &mut [Option<Window<'a, K, V>>; LEVELS],
    ) -> Result<&'a V, Window<'a, K, V>> {
        loop {
            let (window, matched) = self.search(key, 0, path, true);
            let Some(node) = matched else {
                return Err(window);
            };
            if let Some(old) = self.replace_live(node, value) {
                self.last_update[arena::shard_index()].store(window.1, SeqCst);
                return Ok(old);
            }
        }
    }

    fn replace_live(&self, node: &Node<K, V>, value: *mut V) -> Option<&V> {
        let mut old = node.value.load(SeqCst);
        while let Some(previous) = self.value(old) {
            match node.value.compare_exchange(old, value, SeqCst, SeqCst) {
                Ok(_) => return Some(previous),
                Err(actual) => old = actual,
            }
        }
        None
    }

    /// Insert or atomically replace a value, returning the previous value.
    pub fn insert(&self, key: K, value: V) -> Option<&V> {
        let value = self.values.alloc(Value(value)).cast::<V>();
        // Check the shard's last overwrite before building an insertion path.
        // Retained nodes stay readable, and replace_live rejects deleted ones.
        let cached = self.last_update[arena::shard_index()].load(SeqCst);
        if let Some(old) = self
            .node(cached)
            .filter(|(node, _)| node.key == key)
            .and_then(|(node, _)| self.replace_live(node, value))
        {
            return Some(old);
        }
        let mut path = [None; LEVELS];
        let mut window = match self.replace_or_gap(&key, value, &mut path) {
            Ok(old) => return Some(old),
            Err(gap) => gap,
        };
        #[cfg(not(all(test, loom)))]
        let height = crate::height_from_bits(rand::random());
        #[cfg(all(test, loom))]
        let height = LEVELS;
        let raw = self.allocate_node(key, value, height);
        let (node, tower) = self.node(raw).unwrap();
        loop {
            let (slot, next) = window;
            tower[0].store(next, SeqCst);
            if slot.compare_exchange(next, raw, SeqCst, SeqCst).is_ok() {
                break;
            }
            // The candidate remains private on failure. A competing insert
            // of this key turns our operation into a value replacement.
            window = match self.replace_or_gap(&node.key, value, &mut path) {
                Ok(old) => return Some(old),
                Err(gap) => gap,
            };
        }
        self.len.0.fetch_add(1, SeqCst);

        // A stale gap fails CAS if its successor changed or the predecessor
        // froze its link. Only then repeat the search for this level.
        for (level, link) in tower.iter().enumerate().skip(1) {
            let mut gap = path[level].expect("base gap requires a full descent");
            loop {
                let (slot, next) = gap;
                if node.value.load(SeqCst).is_null() {
                    return None;
                }
                // Only this thread can publish this level. Until that CAS,
                // no traversal can reach this outgoing slot or freeze it.
                link.store(next, SeqCst);
                if slot.compare_exchange(next, raw, SeqCst, SeqCst).is_ok() {
                    // Removal may have passed this level just before the CAS.
                    if node.value.load(SeqCst).is_null() {
                        self.find(&node.key, 0);
                        return None;
                    }
                    break;
                }
                gap = self.find(&node.key, level);
            }
        }
        None
    }

    /// Atomically mark a key absent, then help unlink its tower.
    pub fn remove(&self, key: &K) -> Option<&V> {
        let node = self.exact(key)?;
        let old = node.value.swap(ptr::null_mut(), SeqCst);
        let value = self.value(old)?;
        self.len.0.fetch_sub(1, SeqCst);
        self.find(key, 0);
        Some(value)
    }

    pub fn scan<R: RangeBounds<K>>(&self, bounds: R) -> LockFreeRangeIterator<'_, K, V, R> {
        LockFreeRangeIterator::new(self, bounds)
    }
}

#[cfg(test)]
mod tests;
