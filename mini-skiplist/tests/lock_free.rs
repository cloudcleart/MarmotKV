use mini_skiplist::LockFreeSkipList;
use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::{
    collections::BTreeMap,
    ops::Bound::{Excluded, Included, Unbounded},
    sync::{Arc, Barrier},
    thread,
};

#[test]
fn mixed_operations_and_ranges_match_btree_map() {
    let map = LockFreeSkipList::new();
    let mut reference = BTreeMap::new();
    let mut rng = StdRng::seed_from_u64(42);
    let (steps, keys) = if cfg!(miri) { (50, 12) } else { (30000, 500) };
    for step in 0..steps {
        let k = rng.random_range(0..keys);
        match rng.random_range(0..4) {
            0 => assert_eq!(map.remove(&k).copied(), reference.remove(&k)),
            1 => assert_eq!(map.get(&k), reference.get(&k)),
            _ => assert_eq!(map.insert(k, step).copied(), reference.insert(k, step)),
        }
        assert_eq!(map.len(), reference.len());
        if step % 250 == 0 {
            assert!(map.iter().eq(reference.iter()));
        }
    }
    for lo in [Unbounded, Included(2), Excluded(2)] {
        for hi in [Unbounded, Included(9), Excluded(9)] {
            assert!(map.scan((lo, hi)).eq(reference.range((lo, hi))));
        }
    }
    for (key, v) in reference {
        assert_eq!(map.remove(&key), Some(&v));
        assert!(map.remove(&key).is_none());
    }
    assert!(map.is_empty());
    assert_eq!(map.len(), 0);
}

#[test]
fn retired_cursor_and_values_remain_valid() {
    let map = LockFreeSkipList::new();
    for i in [2, 4, 6] {
        map.insert(i, i.to_string());
    }
    let mut it = map.iter();
    let old = map.get(&2).unwrap();
    thread::scope(|s| {
        s.spawn(|| {
            assert_eq!(map.insert(2, "new".into()), Some(old));
            assert_eq!(map.remove(&2).unwrap(), "new");
            map.remove(&4);
            map.insert(2, "again".into());
        });
    });
    assert_eq!(it.value().unwrap(), "2");
    assert_eq!(it.next().unwrap().0, &2);
    assert_eq!(it.next().unwrap().0, &6);
    assert!(!it.is_valid());
    it.seek_to_first();
    assert_eq!(it.value().unwrap(), "again");
    it.seek_to_key(&3);
    assert_eq!(it.key(), Some(&6));
    it.seek_to_key(&7);
    assert!(it.next().is_none());
}

#[test]
fn competing_updates_and_removals_account_for_every_version() {
    let map = LockFreeSkipList::new();
    let workers = if cfg!(miri) { 2 } else { 8 };
    let rounds = if cfg!(miri) { 5 } else { 4000 };
    let start = Barrier::new(workers);
    let mut seen = thread::scope(|s| {
        let handles: Vec<_> = (0..workers)
            .map(|id| {
                let (map, start) = (&map, &start);
                s.spawn(move || {
                    let mut old = Vec::new();
                    start.wait();
                    for i in 0..rounds {
                        let k = i % 4;
                        old.extend(map.insert(k, id * rounds + i).copied());
                        if (i + id) % 3 == 0 {
                            old.extend(map.remove(&k).copied());
                        }
                    }
                    old
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(map.len(), map.iter().count());
    for k in 0..4 {
        seen.extend(map.remove(&k).copied());
    }
    seen.sort_unstable();
    assert!(seen.into_iter().eq(0..workers * rounds));
    assert_eq!(map.len(), 0);
}

#[test]
fn inserting_after_a_disappearing_predecessor_never_loses_a_key() {
    let map = LockFreeSkipList::new();
    let n = if cfg!(miri) { 4 } else { 4000 };
    for k in 0..n {
        map.insert(k * 2, k);
    }
    let start = Barrier::new(3);
    thread::scope(|s| {
        s.spawn(|| {
            start.wait();
            for k in 0..n {
                assert_eq!(map.remove(&(k * 2)), Some(&k));
            }
        });
        s.spawn(|| {
            start.wait();
            for k in 0..n {
                assert_eq!(map.insert(k * 2 + 1, k), None);
            }
        });
        start.wait();
        for _ in 0..if cfg!(miri) { 1 } else { 8 } {
            let mut last = None;
            for (&key, &value) in map.scan(1..2 * n) {
                assert!(last.is_none_or(|p| p < key));
                assert_eq!(key / 2, value);
                last = Some(key);
            }
        }
    });
    assert_eq!(map.len(), n as usize);
    assert!(
        map.iter()
            .map(|(&k, &v)| (k, v))
            .eq((0..n).map(|i| (i * 2 + 1, i)))
    );
    for k in 0..n {
        assert_eq!(map.get(&(k * 2 + 1)), Some(&k));
    }
}

#[test]
fn over_aligned_values_drop_once_across_blocks() {
    #[repr(align(256))]
    struct Value(Arc<()>);
    let token = Arc::new(());
    let replacement = Arc::new(());
    let map = LockFreeSkipList::new();
    let n = if cfg!(miri) { 32 } else { 1000 };
    for i in 0..n {
        map.insert(i, Value(token.clone()));
        // Overwriting moves the current value out of the inline fast path.
        let old = map.insert(i, Value(replacement.clone())).unwrap();
        assert!(Arc::ptr_eq(&token, &old.0));
        assert_eq!(std::ptr::from_ref(old).addr() % 256, 0);
        let v = map.remove(&i).unwrap();
        assert!(Arc::ptr_eq(&replacement, &v.0));
        assert_eq!(std::ptr::from_ref(v).addr() % 256, 0);
    }
    assert_eq!(Arc::strong_count(&token), n + 1);
    assert_eq!(Arc::strong_count(&replacement), n + 1);
    drop(map);
    assert_eq!(Arc::strong_count(&token), 1);
    assert_eq!(Arc::strong_count(&replacement), 1);
}

#[test]
fn zero_sized_entries() {
    let map = LockFreeSkipList::new();
    assert_eq!(map.insert((), ()), None);
    assert_eq!(map.insert((), ()), Some(&()));
    assert_eq!(map.remove(&()), Some(&()));
    assert_eq!(map.insert((), ()), None);
}

#[test]
fn one_panicking_destructor_still_releases_all_retired_blocks() {
    #[repr(align(256))]
    struct Bomb(bool, Arc<()>);
    impl Drop for Bomb {
        fn drop(&mut self) {
            let _ = &self.1;
            assert!(!self.0, "test panic");
        }
    }
    let token = Arc::new(());
    let map = LockFreeSkipList::new();
    for i in 0..32 {
        map.insert(1, Bomb(i == 30, token.clone()));
    }
    map.remove(&1);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(map)));
    assert!(result.is_err());
    assert_eq!(Arc::strong_count(&token), 1);
}

#[test]
fn cached_overwrite_cannot_revive_a_retired_node() {
    let map = LockFreeSkipList::new();
    for k in [1, 3, 2] {
        map.insert(k, k);
    }
    assert_eq!(map.insert(2, 20), Some(&2));
    let saved = map.insert(2, 21).unwrap();
    thread::scope(|scope| {
        scope.spawn(|| {
            assert_eq!(map.remove(&2), Some(&21));
            assert_eq!(map.insert(2, 22), None);
        });
    });
    assert_eq!(map.insert(2, 23), Some(&22));
    assert_eq!(*saved, 20);
    assert_eq!(map.get(&2), Some(&23));
    assert_eq!(map.len(), 3);
    assert!(map.iter().map(|(&k, _)| k).eq([1, 2, 3]));
}

#[test]
fn compact_releases_retired_keys_and_values_across_shards() {
    let mut map = LockFreeSkipList::new();
    let keys: Vec<_> = (0..16).map(Arc::new).collect();
    let old = Arc::new("old");
    let live = Arc::new("live");
    for _ in 0..2 {
        thread::scope(|scope| {
            let (map, old, live) = (&map, &old, &live);
            for pair in keys.chunks(2) {
                scope.spawn(move || {
                    for key in pair {
                        map.insert(key.clone(), old.clone());
                        map.insert(key.clone(), live.clone());
                    }
                    map.remove(&pair[1]);
                });
            }
        });
        assert!(Arc::strong_count(&old) > 1);
        map.compact();
        assert_eq!(map.len(), 8);
        assert_eq!(Arc::strong_count(&old), 1);
        assert_eq!(Arc::strong_count(&live), 9);
        for (i, key) in keys.iter().enumerate() {
            assert_eq!(Arc::strong_count(key), if i % 2 == 0 { 2 } else { 1 });
        }
        assert!(
            map.scan(keys[4].clone()..keys[10].clone())
                .map(|(k, _)| **k)
                .eq([4, 6, 8])
        );
    }
    map.clear();
    assert!(map.is_empty());
    assert_eq!(Arc::strong_count(&live), 1);
    assert!(keys.iter().all(|k| Arc::strong_count(k) == 1));
}

#[test]
fn compact_resets_cached_hints_and_allows_reuse() {
    let mut map = LockFreeSkipList::new();
    map.insert(1, 10);
    map.insert(1, 20);
    map.compact();
    assert_eq!(map.insert(1, 30), Some(&20));
    assert_eq!(map.remove(&1), Some(&30));
    map.compact();
    assert!(map.is_empty());
    assert_eq!(map.insert(1, 40), None);
    assert_eq!(map.get(&1), Some(&40));
}

#[test]
fn compact_survives_clone_and_retired_drop_panics() {
    #[derive(Debug)]
    struct Payload {
        fail_clone: bool,
        fail_drop: bool,
    }
    impl Clone for Payload {
        fn clone(&self) -> Self {
            assert!(!self.fail_clone, "clone panic");
            Self {
                fail_clone: false,
                fail_drop: false,
            }
        }
    }
    impl Drop for Payload {
        fn drop(&mut self) {
            assert!(!self.fail_drop, "drop panic");
        }
    }
    let mut map = LockFreeSkipList::new();
    let good = || Payload {
        fail_clone: false,
        fail_drop: false,
    };
    map.insert(1, good());
    map.insert(
        2,
        Payload {
            fail_clone: true,
            fail_drop: true,
        },
    );
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| map.compact())).is_err());
    assert!(map.get(&2).unwrap().fail_clone);
    map.insert(2, good());
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| map.compact())).is_err());
    assert_eq!(map.len(), 2);
    assert!(map.remove(&2).is_some());
    map.compact();
    assert!(map.iter().map(|(&k, _)| k).eq([1]));
}
