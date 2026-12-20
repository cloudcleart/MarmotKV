//! One writer publishes fully initialized, immutable entries. Readers only
//! follow acquire-loaded links. All allocations live until exclusive Drop.
use std::{
    alloc::Layout,
    marker::PhantomData,
    mem,
    ops::{Bound, RangeBounds},
    ptr, slice,
    sync::atomic::Ordering::{Acquire, Relaxed, Release},
};

#[cfg(all(test, loom))]
use loom::sync::{
    Mutex,
    atomic::{AtomicPtr, AtomicUsize},
};
#[cfg(not(all(test, loom)))]
use std::sync::{
    Mutex,
    atomic::{AtomicPtr, AtomicUsize},
};

use crate::{MAX_HEIGHT, arena::Arena};

type Link<K, V> = AtomicPtr<Node<K, V>>;

struct Node<K, V> {
    key: K,
    initial: V,
    latest: AtomicPtr<Revision<V>>,
    height: usize,
}

// Overwrites never mutate a value that an iterator or get() may still borrow.
struct Revision<V> {
    value: V,
    older: *mut Self,
}

impl<K, V> Node<K, V> {
    fn layout(height: usize) -> (Layout, usize) {
        Layout::new::<Self>()
            .extend(Layout::array::<Link<K, V>>(height).unwrap())
            .expect("node layout overflow")
    }

    fn value(&self) -> &V {
        let latest = self.latest.load(Acquire);
        // SAFETY: Release-published revisions are immutable and kept by the
        // same arena as this node. A null pointer selects the inline value.
        unsafe { latest.as_ref() }.map_or(&self.initial, |r| &r.value)
    }
}

// Retain the provenance of the full allocation when addressing trailing links.
type Entry<'a, K, V> = (&'a Node<K, V>, &'a [Link<K, V>]);

fn load<K, V>(link: &Link<K, V>) -> Option<Entry<'_, K, V>> {
    let raw = link.load(Acquire);
    // SAFETY: Only insert publishes links. The header and all height slots
    // are initialized before publication, and no node is ever unlinked.
    unsafe {
        let node = raw.as_ref()?;
        let offset = Node::<K, V>::layout(1).1;
        let tail = raw.cast::<u8>().add(offset).cast();
        Some((node, slice::from_raw_parts(tail, node.height)))
    }
}

/// An arena-backed ordered map with serialized writers and lock-free reads.
///
/// Inserts and updates take a writer mutex. Lookups and scans never take it.
/// A replaced value remains valid until the entire list is dropped.
/// There is no physical deletion. Use a tombstone for a logical deletion.
/// Key comparisons must not reenter the writer. A panic inside the write
/// critical section poisons the mutex and subsequent writes will panic.
///
/// Sharing a writable map requires Send as well as Sync for each payload.
/// ```compile_fail,E0277
/// fn shared<T: Sync>() {}
/// shared::<mini_skiplist::concurrent::SwmrSkipList<u32, std::sync::MutexGuard<'static, u32>>>();
/// ```
pub struct SwmrSkipList<K, V> {
    head: [Link<K, V>; MAX_HEIGHT],
    writer: Mutex<Arena>,
    height: AtomicUsize,
    len: AtomicUsize,
    // Same ownership constraints as RwLock: shared insert transfers ownership
    // across threads, and readers may hold shared references concurrently.
    owned: PhantomData<std::sync::RwLock<(K, V)>>,
}

impl<K, V> Default for SwmrSkipList<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> SwmrSkipList<K, V> {
    pub fn new() -> Self {
        Self {
            head: std::array::from_fn(|_| AtomicPtr::new(ptr::null_mut())),
            writer: Mutex::new(Arena::new()),
            height: AtomicUsize::new(1),
            len: AtomicUsize::new(0),
            owned: PhantomData,
        }
    }

    /// Count of distinct keys. May lag publication during an insertion.
    pub fn len(&self) -> usize {
        self.len.load(Acquire)
    }

    pub fn is_empty(&self) -> bool {
        self.head[0].load(Acquire).is_null()
    }

    /// Reserved bytes including all older revisions. Takes the writer lock.
    pub fn memory_usage(&self) -> usize {
        self.writer
            .lock()
            .expect("skip list writer panicked")
            .memory_usage()
    }

    /// Ascending, weakly consistent traversal. Concurrent inserts ahead of
    /// the cursor may be seen. Each key is yielded at most once per pass.
    pub fn iter(&self) -> SwmrIterator<'_, K, V> {
        SwmrIterator::at(self, load(&self.head[0]))
    }
}

impl<K: Ord, V> SwmrSkipList<K, V> {
    // The writer records incoming slots. A reader only needs the level-zero
    // candidate. A stale height merely starts the search at a lower level.
    fn search<'a>(
        &'a self,
        key: &K,
        mut record: impl FnMut(usize, &'a Link<K, V>),
    ) -> Option<Entry<'a, K, V>> {
        let mut links = &self.head[..];
        for level in (0..self.height.load(Relaxed)).rev() {
            loop {
                let candidate = load(&links[level]);
                match candidate {
                    Some((node, next)) if node.key < *key => links = next,
                    _ => {
                        record(level, &links[level]);
                        if level == 0 {
                            return candidate;
                        }
                        break;
                    }
                }
            }
        }
        unreachable!("level zero is always searched")
    }

    pub fn get(&self, key: &K) -> Option<&V> {
        let (node, _) = self.search(key, |_, _| {})?;
        (node.key == *key).then(|| node.value())
    }

    /// Return the previous value, if any. The original key is retained.
    pub fn insert(&self, key: K, value: V) -> Option<&V> {
        let mut arena = self.writer.lock().expect("skip list writer panicked");
        let mut slots = self.head.each_ref();
        if let Some((node, _)) = self
            .search(&key, |level, slot| slots[level] = slot)
            .filter(|(node, _)| node.key == key)
        {
            let old = node.value();
            let older = node.latest.load(Relaxed);
            let raw = arena
                .alloc(Layout::new::<Revision<V>>())
                .cast::<Revision<V>>()
                .as_ptr();
            // SAFETY: Fresh, aligned space for exactly one revision. No reader
            // can reach it until the following release store.
            unsafe { raw.write(Revision { value, older }) };
            node.latest.store(raw, Release);
            return Some(old);
        }

        #[cfg(not(all(test, loom)))]
        let height = crate::height_from_bits(crate::random_bits());
        // Exercise both base and upper publication in every model execution.
        #[cfg(all(test, loom))]
        let height = 2;
        let (layout, offset) = Node::<K, V>::layout(height);
        let raw = arena.alloc(layout).cast::<Node<K, V>>().as_ptr();
        let latest = AtomicPtr::new(ptr::null_mut());
        // SAFETY: The layout reserves a disjoint aligned header and height
        // atomic slots. The writer has exclusive access until publication.
        unsafe {
            let tail = raw.cast::<u8>().add(offset).cast::<Link<K, V>>();
            for (level, slot) in slots[..height].iter().enumerate() {
                tail.add(level).write(AtomicPtr::new(slot.load(Relaxed)));
            }
            raw.write(Node {
                key,
                initial: value,
                latest,
                height,
            });
        }
        // Level zero is the insertion point. All higher levels are shortcuts.
        for slot in &slots[..height] {
            slot.store(raw, Release);
        }
        if height > self.height.load(Relaxed) {
            self.height.store(height, Relaxed);
        }
        self.len.fetch_add(1, Release);
        None
    }

    /// Scan a bounded range with the same visibility rules as iter().
    pub fn scan<R: RangeBounds<K>>(&self, bounds: R) -> SwmrRangeIterator<'_, K, V, R> {
        crate::iterator::check_bounds(&bounds);
        let first = match bounds.start_bound() {
            Bound::Unbounded => load(&self.head[0]),
            Bound::Included(k) => self.search(k, |_, _| {}),
            Bound::Excluded(k) => match self.search(k, |_, _| {}) {
                Some((node, links)) if node.key == *k => load(&links[0]),
                candidate => candidate,
            },
        };
        SwmrRangeIterator {
            iter: SwmrIterator::at(self, first),
            bounds,
        }
    }
}

/// A borrowed cursor. Key and value are fixed when the cursor reaches an entry.
pub struct SwmrIterator<'a, K, V> {
    list: &'a SwmrSkipList<K, V>,
    current: Option<(&'a K, &'a V, &'a Link<K, V>)>,
}

impl<'a, K, V> SwmrIterator<'a, K, V> {
    fn at(list: &'a SwmrSkipList<K, V>, entry: Option<Entry<'a, K, V>>) -> Self {
        Self {
            list,
            current: entry.map(|(node, links)| (&node.key, node.value(), &links[0])),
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
        *self = Self::at(self.list, self.list.search(key, |_, _| {}));
    }
}

impl<'a, K, V> Iterator for SwmrIterator<'a, K, V> {
    type Item = (&'a K, &'a V);
    fn next(&mut self) -> Option<Self::Item> {
        let (key, value, link) = self.current?;
        *self = Self::at(self.list, load(link));
        Some((key, value))
    }
}

/// An ascending range scan that owns its bounds.
pub struct SwmrRangeIterator<'a, K, V, R> {
    iter: SwmrIterator<'a, K, V>,
    bounds: R,
}

impl<'a, K: Ord, V, R: RangeBounds<K>> Iterator for SwmrRangeIterator<'a, K, V, R> {
    type Item = (&'a K, &'a V);
    fn next(&mut self) -> Option<Self::Item> {
        match self.bounds.end_bound() {
            Bound::Included(end) if self.iter.key()? > end => None,
            Bound::Excluded(end) if self.iter.key()? >= end => None,
            _ => self.iter.next(),
        }
    }
}

impl<K, V> Drop for SwmrSkipList<K, V> {
    fn drop(&mut self) {
        if !mem::needs_drop::<Node<K, V>>() && !mem::needs_drop::<Link<K, V>>() {
            return;
        }

        // Advance both cursors before calling user destructors. The guard
        // resumes at the next owned object if a destructor unwinds.
        struct Drain<K, V> {
            next: *mut Node<K, V>,
            revision: *mut Revision<V>,
        }
        impl<K, V> Drain<K, V> {
            fn finish(&mut self) {
                // SAFETY: Drop has exclusive access and the arena is still live.
                // Level zero owns each node once. Each node owns one disjoint,
                // newest-to-oldest chain of immutable revisions.
                unsafe {
                    loop {
                        while !self.revision.is_null() {
                            let raw = self.revision;
                            self.revision = (*raw).older;
                            ptr::drop_in_place(raw);
                        }
                        if self.next.is_null() {
                            break;
                        }
                        let raw = self.next;
                        let tail = raw
                            .cast::<u8>()
                            .add(Node::<K, V>::layout(1).1)
                            .cast::<Link<K, V>>();
                        self.next = (*tail).load(Relaxed);
                        self.revision = (*raw).latest.load(Relaxed);
                        ptr::drop_in_place(ptr::slice_from_raw_parts_mut(tail, (*raw).height));
                        ptr::drop_in_place(raw);
                    }
                }
            }
        }
        impl<K, V> Drop for Drain<K, V> {
            fn drop(&mut self) {
                self.finish();
            }
        }
        Drain {
            next: self.head[0].load(Relaxed),
            revision: ptr::null_mut(),
        }
        .finish();
    }
}
