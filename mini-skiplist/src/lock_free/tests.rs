#![forbid(unsafe_code)]

use super::{LockFreeSkipList, SeqCst, frozen};
#[cfg(not(loom))]
use std::thread;

#[cfg(not(loom))]
#[test]
fn every_level_visits_the_same_live_towers_after_churn() {
    let list = LockFreeSkipList::new();
    let n = if cfg!(miri) { 6 } else { 512 };
    let rounds = if cfg!(miri) { 1 } else { 12 };
    thread::scope(|s| {
        for id in 0..4 {
            let list = &list;
            s.spawn(move || {
                for pass in 0..rounds {
                    for i in 0..n {
                        let k = (i + id * 7) % n;
                        if (k + id + pass) % 3 == 0 {
                            list.remove(&k);
                        } else {
                            list.insert(k, id);
                        }
                    }
                }
            });
        }
    });
    list.assert_levels();
}

impl<K: Ord, V> LockFreeSkipList<K, V> {
    pub(crate) fn assert_levels(&self) {
        // Inspect links directly, before a lookup can help finish any deletion.
        let mut slots = self.head.each_ref();
        let mut last = None;
        let mut count = 0;
        loop {
            let raw = slots[0].load(SeqCst);
            assert!(!frozen(raw));
            let Some((node, tower)) = self.node(raw) else {
                break;
            };
            assert!(!node.value.load(SeqCst).is_null());
            assert!(last.is_none_or(|k| k < &node.key));
            for (slot, next) in slots.iter_mut().zip(tower) {
                assert_eq!(slot.load(SeqCst), raw);
                *slot = next;
            }
            last = Some(&node.key);
            count += 1;
        }
        assert!(slots.iter().all(|s| s.load(SeqCst).is_null()));
        assert_eq!(self.len(), count);
    }
}

#[cfg(not(loom))]
#[test]
fn concurrent_towers_are_inline_and_unpublished_keys_drop_once() {
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    #[repr(align(256))]
    struct Key<'a>(usize, &'a AtomicUsize);
    impl Drop for Key<'_> {
        fn drop(&mut self) {
            self.1.fetch_add(1, Relaxed);
        }
    }
    // Force collisions even when the runtime assigns consecutive indices.
    let writers = super::arena::SHARDS + 1;
    let drops = AtomicUsize::new(0);
    let list = LockFreeSkipList::<Key<'_>, u64>::new();
    thread::scope(|scope| {
        for writer in 0..writers {
            let list = &list;
            let drops = &drops;
            scope.spawn(move || {
                let mut records = Vec::new();
                for height in 1..=super::LEVELS {
                    let id = writer * super::LEVELS + height;
                    let raw = list.allocate_node(Key(id, drops), std::ptr::null_mut(), height);
                    records.push((raw, id, height));
                }
                for (raw, id, height) in records {
                    let (node, tower) = list.node(raw).unwrap();
                    assert_eq!(node.key.0, id);
                    assert_eq!(raw.addr() % 256, 0);
                    assert_eq!(tower.as_ptr().addr(), raw.addr() + size_of_val(node));
                    assert_eq!(tower.len(), height);
                    assert!(tower.iter().all(|link| link.load(SeqCst).is_null()));
                }
            });
        }
    });
    assert_eq!(drops.load(Relaxed), 0);
    drop(list);
    assert_eq!(drops.load(Relaxed), writers * super::LEVELS);
}

#[cfg(not(loom))]
#[test]
fn oversized_records_survive_block_rollover() {
    let list = LockFreeSkipList::new();
    for i in 0..3u8 {
        list.insert([i; 4096], [i; 4097]);
    }
    for i in 0..3u8 {
        assert_eq!(list.get(&[i; 4096]), Some(&[i; 4097]));
    }
}

#[cfg(not(loom))]
#[test]
fn compact_preserves_live_tower_heights_after_churn() {
    let mut map = LockFreeSkipList::new();
    let n = if cfg!(miri) { 16 } else { 1024 };
    for k in (0..n).rev() {
        map.insert(k, k);
        map.insert(k, k + 1);
        if k % 3 == 0 {
            map.remove(&k);
        }
    }
    let heights = |list: &LockFreeSkipList<i32, i32>| {
        list.iter()
            .map(|(k, v)| (*k, *v, list.exact(k).unwrap().height))
            .collect::<Vec<_>>()
    };
    let before = heights(&map);
    map.compact();
    map.assert_levels();
    assert_eq!(heights(&map), before);
}
