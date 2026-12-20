//! CAS-based ordered map. Level zero is authoritative. Only the inserting
//! thread builds a node's upper levels, and any traversal can help unlink it.
//! A tagged outgoing link is frozen forever. Never bypass a deleted node
//! before freezing its successor, or a concurrent insertion could be lost.

mod arena;
mod iterator;

#[cfg(all(test, loom))]
use loom::sync::atomic::{AtomicPtr, AtomicUsize, fence};
#[cfg(not(all(test, loom)))]
use std::sync::atomic::{AtomicPtr, AtomicUsize, fence};
use std::{
    alloc::Layout,
    cmp::Ordering as CmpOrdering,
    mem::MaybeUninit,
    ops::RangeBounds,
    ptr,
    sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release, SeqCst},
};

use arena::{Record, ShardedArena, Value};
pub use iterator::{LockFreeIterator, LockFreeRangeIterator};

#[cfg(not(all(test, loom)))]
const LEVELS: usize = crate::MAX_HEIGHT;
#[cfg(all(test, loom))]
const LEVELS: usize = 2;

type Link<K, V> = AtomicPtr<Node<K, V>>;
type Entry<'a, K, V> = (&'a Node<K, V>, &'a [Link<K, V>]);
type LiveEntry<'a, K, V> = (&'a Node<K, V>, &'a V, &'a Link<K, V>);
type Window<'a, K, V> = (&'a Link<K, V>, *mut Node<K, V>);

// Every allocated or inline value address is at least 2-byte aligned, so
// address 1 uniquely identifies the inline initial value stored inside `Node`.
fn inline_sentinel<V>() -> *mut V {
    ptr::without_provenance_mut(1)
}

#[repr(align(2))]
struct Inline<V>(V);

const HAS_INITIAL_BIT: usize = 1 << (usize::BITS - 1);

// Reserve the low bit of each pointer for the outgoing-link freeze mark.
#[repr(align(2))]
struct Node<K, V> {
    key: K,
    initial: MaybeUninit<Inline<V>>,
    value: AtomicPtr<V>,
    height_and_inline: usize,
}

impl<K, V> Node<K, V> {
    #[inline]
    fn height(&self) -> usize {
        self.height_and_inline & !HAS_INITIAL_BIT
    }

    #[inline]
    fn has_initial(&self) -> bool {
        self.height_and_inline & HAS_INITIAL_BIT != 0
    }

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

impl<K, V> Drop for Node<K, V> {
    fn drop(&mut self) {
        if self.has_initial() {
            // SAFETY: `allocate_node` sets `HAS_INITIAL_BIT` only when `initial`
            // was initialized, and `Drop` runs at most once per node.
            unsafe { self.initial.assume_init_drop() };
        }
    }
}

// SAFETY: Height is immutable. Only the number of trailing atomic pointers
// varies, and these have no destructor.
unsafe impl<K, V> Record for Node<K, V> {
    fn layout(&self) -> Layout {
        Self::storage(self.height()).0.pad_to_align()
    }
}

fn frozen<T>(p: *mut T) -> bool {
    p.addr() & 1 != 0
}
fn untag<T>(p: *mut T) -> *mut T {
    p.map_addr(|addr| addr & !1)
}

fn freeze<T>(link: &AtomicPtr<T>) -> *mut T {
    let mut next = link.load(Acquire);
    while !frozen(next) {
        let marked = next.map_addr(|addr| addr | 1);
        match link.compare_exchange(next, marked, AcqRel, Acquire) {
            Ok(_) => return next,
            Err(actual) => next = actual,
        }
    }
    untag(next)
}

// Keep write-heavy metadata off the head links' cache lines.
#[repr(align(128))]
struct Hot {
    len: AtomicUsize,
    max_height: AtomicUsize,
}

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
    hot: Hot,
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
            hot: Hot {
                len: AtomicUsize::new(0),
                max_height: AtomicUsize::new(1),
            },
            last_update: std::array::from_fn(|_| AtomicPtr::new(ptr::null_mut())),
        }
    }

    /// Exact after writers finish. During updates the counter may lag the
    /// links, including a removal overtaking its insertion's increment.
    pub fn len(&self) -> usize {
        (self.hot.len.load(Acquire) as isize).max(0) as usize
    }

    pub fn is_empty(&self) -> bool {
        let head = &self.head[0];
        loop {
            let raw = head.load(Acquire);
            let Some((node, tower)) = self.node(raw) else {
                return true;
            };
            if !node.value.load(Acquire).is_null() {
                return false;
            }
            let next = freeze(&tower[0]);
            let _ = head.compare_exchange(raw, next, AcqRel, Acquire);
        }
    }

    fn allocate_node(&self, key: K, initial: V, height: usize) -> *mut Node<K, V> {
        self.allocate_node_raw(
            key,
            MaybeUninit::new(Inline(initial)),
            inline_sentinel(),
            height | HAS_INITIAL_BIT,
        )
    }

    fn allocate_node_external(&self, key: K, value: *mut V, height: usize) -> *mut Node<K, V> {
        self.allocate_node_raw(key, MaybeUninit::uninit(), value, height)
    }

    fn allocate_node_raw(
        &self,
        key: K,
        initial: MaybeUninit<Inline<V>>,
        value: *mut V,
        height_and_inline: usize,
    ) -> *mut Node<K, V> {
        let height = height_and_inline & !HAS_INITIAL_BIT;
        let raw = self.nodes.alloc(Node {
            key,
            initial,
            value: AtomicPtr::new(value),
            height_and_inline,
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
            let tower = std::slice::from_raw_parts(Node::tower(raw), node.height());
            Some((node, tower))
        }
    }

    fn value_of<'a>(&'a self, node: &'a Node<K, V>, raw: *mut V) -> Option<&'a V> {
        if raw.is_null() {
            return None;
        }
        if raw.addr() == 1 {
            // SAFETY: The inline sentinel is only ever written when `initial`
            // was initialized in `allocate_node`, and `initial` is immutable.
            return Some(unsafe { &node.initial.assume_init_ref().0 });
        }
        // SAFETY: Non-null, non-sentinel pointers refer to immutable values
        // stored in this list's arenas and retained until drop.
        unsafe { raw.as_ref() }
    }

    /// Weakly consistent, ascending traversal. Concurrent changes ahead of
    /// the cursor may be observed. No snapshot is taken.
    pub fn iter(&self) -> LockFreeIterator<'_, K, V> {
        LockFreeIterator::at(self, self.head[0].load(Acquire))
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
        let fresh = Self::new();
        let mut tails = fresh.head.each_ref();
        let mut count = 0;
        let mut max_h = 1;
        let mut raw = self.head[0].load(Relaxed);
        while let Some((node, tower)) = self.node(raw) {
            raw = tower[0].load(Relaxed);
            let Some(value) = self.value_of(node, node.value.load(Relaxed)) else {
                continue;
            };
            // Level zero is already sorted. Append at each original level
            // without comparisons, random heights or repeated searches.
            let height = node.height();
            let copy = fresh.allocate_node(node.key.clone(), value.clone(), height);
            let (_, links) = fresh.node(copy).unwrap();
            for (tail, link) in tails.iter_mut().zip(links) {
                tail.store(copy, Relaxed);
                *tail = link;
            }
            max_h = max_h.max(height);
            count += 1;
        }
        fresh.hot.len.store(count, Relaxed);
        fresh.hot.max_height.store(max_h, Relaxed);
        // Replace the head, arenas and cached hints together before any
        // destructor can panic. No old pointer escapes the exclusive borrow.
        drop(std::mem::replace(self, fresh));
    }
}

impl<K: Ord, V> LockFreeSkipList<K, V> {
    // Find an incoming slot and its observed successor. A CAS validates both
    // the successor and that the predecessor has not been frozen meanwhile.
    fn find(&self, key: &K, bottom: usize) -> Window<'_, K, V> {
        self.search(|stored| stored.cmp(key), bottom, &mut [], false)
            .0
    }

    // Inserts record upper-level gaps during the same descent. Exact lookups
    // can stop at any live match. Cleanup and scans need the requested level.
    #[inline]
    fn search<'a>(
        &'a self,
        compare: impl Fn(&K) -> CmpOrdering,
        bottom: usize,
        path: &mut [Option<Window<'a, K, V>>],
        stop_on_match: bool,
    ) -> (Window<'a, K, V>, Option<Entry<'a, K, V>>) {
        'retry: loop {
            let mut links = &self.head[..];
            let top = self
                .hot
                .max_height
                .load(Relaxed)
                .max(bottom + 1)
                .min(LEVELS);
            for level in (bottom..top).rev() {
                loop {
                    let slot = &links[level];
                    let raw = slot.load(Acquire);
                    if frozen(raw) {
                        continue 'retry;
                    }
                    if let Some((node, tower)) = self.node(raw) {
                        if node.value.load(Acquire).is_null() {
                            let next = freeze(&tower[level]);
                            // A failed CAS means another writer changed this
                            // slot. Reload it before advancing or descending.
                            let _ = slot.compare_exchange(raw, next, AcqRel, Acquire);
                            continue;
                        }
                        let order = compare(&node.key);
                        if order.is_lt() {
                            links = tower;
                            continue;
                        }
                        // Upper links are published only after the base CAS.
                        // Never cache a gap in front of an equal key.
                        if stop_on_match && order.is_eq() {
                            return ((slot, raw), Some((node, tower)));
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

    fn find_ge_live(&self, compare: impl Fn(&K) -> CmpOrdering) -> Option<LiveEntry<'_, K, V>> {
        loop {
            let ((slot, raw), matched) = self.search(&compare, 0, &mut [], true);
            let (node, tower) = match matched {
                Some(entry) => entry,
                None => self.node(raw)?,
            };
            let observed = node.value.load(Acquire);
            let Some(value) = self.value_of(node, observed) else {
                // A deleted candidate's successor may skip a closer insertion.
                continue;
            };

            // An exact match is the bound while live. An inline initial value
            // cannot be restored, so it was already valid at the slot load.
            // For replacements, bracket a fresh level-zero slot check with
            // identical value pointers (arena values are never reused).
            if matched.is_none()
                && observed != inline_sentinel()
                && (slot.load(Acquire) != raw || node.value.load(Acquire) != observed)
            {
                continue;
            }
            return Some((node, value, &tower[0]));
        }
    }

    fn next_live(&self, mut raw: *mut Node<K, V>) -> Option<LiveEntry<'_, K, V>> {
        while let Some((node, tower)) = self.node(raw) {
            if let Some(value) = self.value_of(node, node.value.load(Acquire)) {
                return Some((node, value, &tower[0]));
            }
            raw = tower[0].load(Acquire);
        }
        None
    }

    fn exact(&self, key: &K) -> Option<&Node<K, V>> {
        self.search(|stored| stored.cmp(key), 0, &mut [], true)
            .1
            .map(|(node, _)| node)
    }

    pub fn get(&self, key: &K) -> Option<&V> {
        let node = self.exact(key)?;
        self.value_of(node, node.value.load(Acquire))
    }

    /// Look up a borrowed target without constructing an owned key.
    /// Compare each stored key to the target in the same order as `K::cmp`.
    pub fn get_by(&self, compare: impl Fn(&K) -> CmpOrdering) -> Option<&V> {
        let (node, _) = self.search(compare, 0, &mut [], true).1?;
        self.value_of(node, node.value.load(Acquire))
    }

    /// Return the first live entry whose key is `>=` the target according to
    /// `compare`, without constructing an owned key or range iterator.
    /// Concurrent changes can cause retries. The comparator must consistently
    /// compare stored keys against the same target in key order.
    pub fn lower_bound_by(&self, compare: impl Fn(&K) -> CmpOrdering) -> Option<(&K, &V)> {
        let (node, value, _) = self.find_ge_live(compare)?;
        Some((&node.key, value))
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
            let (window, matched) = self.search(|stored| stored.cmp(key), 0, path, true);
            let Some((node, _)) = matched else {
                return Err(window);
            };
            if let Some(old) = self.replace_live(node, value) {
                self.last_update[arena::shard_index()].store(window.1, Release);
                return Ok(old);
            }
        }
    }

    fn replace_live<'a>(&'a self, node: &'a Node<K, V>, value: *mut V) -> Option<&'a V> {
        let mut old = node.value.load(Acquire);
        while let Some(previous) = self.value_of(node, old) {
            match node.value.compare_exchange(old, value, AcqRel, Acquire) {
                Ok(_) => return Some(previous),
                Err(actual) => old = actual,
            }
        }
        None
    }

    fn record_height(&self, height: usize) {
        let mut max_h = self.hot.max_height.load(Relaxed);
        while height > max_h {
            match self
                .hot
                .max_height
                .compare_exchange_weak(max_h, height, Relaxed, Relaxed)
            {
                Ok(_) => break,
                Err(actual) => max_h = actual,
            }
        }
    }

    /// Insert or atomically replace a value, returning the previous value.
    pub fn insert(&self, key: K, value: V) -> Option<&V> {
        let shard = arena::shard_index();
        // Fast path for repeated overwrites on the same shard.
        let cached = self.last_update[shard].load(Acquire);
        if let Some((node, _)) = self.node(cached).filter(|(node, _)| node.key == key)
            && !node.value.load(Acquire).is_null()
        {
            let val_ptr = self.values.alloc(Value(value)).cast::<V>();
            if let Some(old) = self.replace_live(node, val_ptr) {
                return Some(old);
            }
            // Cached node was concurrently deleted; fall through reusing `val_ptr`.
            return self.insert_with_allocated_value(key, val_ptr);
        }

        let mut path = [None; LEVELS];
        let (window, matched) = self.search(|stored| stored.cmp(&key), 0, &mut path, true);
        if let Some((node, _)) = matched {
            let val_ptr = self.values.alloc(Value(value)).cast::<V>();
            if let Some(old) = self.replace_live(node, val_ptr) {
                self.last_update[shard].store(window.1, Release);
                return Some(old);
            }
            return self.insert_with_allocated_value(key, val_ptr);
        }

        // Common path for unique keys: store `value` inline inside `Node` with
        // a single arena allocation and zero `values` arena writes.
        #[cfg(not(all(test, loom)))]
        let height = crate::height_from_bits(crate::random_bits());
        #[cfg(all(test, loom))]
        let height = LEVELS;
        let raw = self.allocate_node(key, value, height);
        let (node, tower) = self.node(raw).unwrap();
        let mut window = window;
        loop {
            let (slot, next) = window;
            tower[0].store(next, Relaxed);
            if slot.compare_exchange(next, raw, AcqRel, Acquire).is_ok() {
                break;
            }
            // The candidate remains private on failure. Reuse its inline value
            // slot if a competing insert published this key first.
            // SAFETY: `allocate_node` initialized `node.initial`.
            let inline_ptr = ptr::from_ref(unsafe { &node.initial.assume_init_ref().0 }).cast_mut();
            window = match self.replace_or_gap(&node.key, inline_ptr, &mut path) {
                Ok(old) => return Some(old),
                Err(gap) => gap,
            };
        }
        self.finish_insert(raw, node, tower, height, &path);
        None
    }

    #[cold]
    fn insert_with_allocated_value(&self, key: K, val_ptr: *mut V) -> Option<&V> {
        let mut path = [None; LEVELS];
        let mut window = match self.replace_or_gap(&key, val_ptr, &mut path) {
            Ok(old) => return Some(old),
            Err(gap) => gap,
        };
        #[cfg(not(all(test, loom)))]
        let height = crate::height_from_bits(crate::random_bits());
        #[cfg(all(test, loom))]
        let height = LEVELS;
        let raw = self.allocate_node_external(key, val_ptr, height);
        let (node, tower) = self.node(raw).unwrap();
        loop {
            let (slot, next) = window;
            tower[0].store(next, Relaxed);
            if slot.compare_exchange(next, raw, AcqRel, Acquire).is_ok() {
                break;
            }
            window = match self.replace_or_gap(&node.key, val_ptr, &mut path) {
                Ok(old) => return Some(old),
                Err(gap) => gap,
            };
        }
        self.finish_insert(raw, node, tower, height, &path);
        None
    }

    fn finish_insert<'a>(
        &'a self,
        raw: *mut Node<K, V>,
        node: &'a Node<K, V>,
        tower: &'a [Link<K, V>],
        height: usize,
        path: &[Option<Window<'a, K, V>>; LEVELS],
    ) {
        self.hot.len.fetch_add(1, Relaxed);
        self.record_height(height);

        // A stale gap fails CAS if its successor changed or the predecessor
        // froze its link. Only then repeat the search for this level.
        for (level, link) in tower.iter().enumerate().skip(1) {
            let mut gap = path[level].unwrap_or((&self.head[level], ptr::null_mut()));
            loop {
                let (slot, next) = gap;
                if node.value.load(Acquire).is_null() {
                    return;
                }
                // Only this thread can publish this level. Until that CAS,
                // no traversal can reach this outgoing slot or freeze it.
                link.store(next, Relaxed);
                if slot.compare_exchange(next, raw, AcqRel, Acquire).is_ok() {
                    // Pair with `remove`'s fence so either this thread observes
                    // the null value or `remove`'s cleanup observes this link.
                    fence(SeqCst);
                    if node.value.load(Acquire).is_null() {
                        self.find(&node.key, 0);
                        return;
                    }
                    break;
                }
                gap = self.find(&node.key, level);
            }
        }
    }

    /// Atomically mark a key absent, then help unlink its tower.
    pub fn remove(&self, key: &K) -> Option<&V> {
        let node = self.exact(key)?;
        let old = node.value.swap(ptr::null_mut(), AcqRel);
        let value = self.value_of(node, old)?;
        // Pair with upper-level CAS's fence so cleanup observes any upper link
        // published concurrently with this removal.
        fence(SeqCst);
        self.hot.len.fetch_sub(1, Relaxed);
        self.find(key, 0);
        Some(value)
    }

    pub fn scan<R: RangeBounds<K>>(&self, bounds: R) -> LockFreeRangeIterator<'_, K, V, R> {
        LockFreeRangeIterator::new(self, bounds)
    }
}

#[cfg(test)]
mod tests;
