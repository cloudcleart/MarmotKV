use mini_skiplist::concurrent::{RwLockSkipList, SwmrSkipList};
use std::{
    collections::BTreeMap,
    ops::Bound::{Excluded, Included, Unbounded},
    sync::{Arc, Barrier},
    thread,
};

#[test]
fn locked_reads_and_writes() {
    let list = RwLockSkipList::new();
    assert!(list.is_empty());
    let n = if cfg!(miri) { 8 } else { 1000 };
    thread::scope(|s| {
        for t in 0..4 {
            let list = &list;
            s.spawn(move || {
                for i in 0..n {
                    let k = t * n + i;
                    assert_eq!(list.insert(k, k), None);
                    assert_eq!(list.get(&k), Some(k));
                }
            });
        }
    });
    assert_eq!(list.len(), 4 * n);
    assert_eq!(list.insert(1, 42), Some(1));
    assert!(list.read().scan(1..3).eq([(&1, &42), (&2, &2)]));
}

#[test]
fn matches_btree_map_after_inserts_and_overwrites() {
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    let list = SwmrSkipList::new();
    let mut reference = BTreeMap::new();
    let mut rng = StdRng::seed_from_u64(42);
    let (count, keys) = if cfg!(miri) { (48, 24) } else { (30000, 8000) };
    assert!(list.is_empty());
    assert_eq!(list.iter().next(), None);
    for value in 0..count {
        let key = rng.random_range(0..keys);
        assert_eq!(
            list.insert(key, value).copied(),
            reference.insert(key, value)
        );
    }
    assert_eq!(list.len(), reference.len());
    assert!(list.iter().eq(reference.iter()));
    for key in 0..=keys {
        assert_eq!(list.get(&key), reference.get(&key));
    }
    for lower in [Unbounded, Included(2), Excluded(2)] {
        for upper in [Unbounded, Included(12), Excluded(12)] {
            assert!(
                list.scan((lower, upper))
                    .eq(reference.range((lower, upper)))
            );
        }
    }
}

#[test]
fn cursor_keeps_its_value_across_writes_and_can_seek_again() {
    let list = SwmrSkipList::new();
    list.insert(1, String::from("one"));
    list.insert(4, String::from("four"));
    let first = list.get(&1).unwrap();
    let mut it = list.iter();
    thread::scope(|s| {
        s.spawn(|| {
            assert_eq!(list.insert(1, String::from("new")), Some(first));
            list.insert(2, String::from("two"));
        });
    });
    assert_eq!(it.value().unwrap(), "one");
    assert_eq!(it.next().unwrap().1, "one");
    assert_eq!(it.key(), Some(&2));
    it.seek_to_key(&3);
    assert_eq!(it.next().unwrap().0, &4);
    assert!(!it.is_valid());
    it.seek_to_first();
    assert_eq!(it.value().unwrap(), "new");
    assert!(
        list.scan((Excluded(1), Excluded(4)))
            .map(|(k, _)| *k)
            .eq([2])
    );
    assert!(list.scan(2..2).next().is_none());
}

#[test]
#[should_panic(expected = "both bounds exclude")]
fn rejects_empty_exclusive_pair() {
    let list = SwmrSkipList::<u32, u32>::new();
    let _ = list.scan((Excluded(1), Excluded(1)));
}

#[test]
fn scans_stay_ordered_during_parallel_writes() {
    let list = SwmrSkipList::new();
    let writers = 4;
    let readers = 4;
    let start = Barrier::new(writers + readers);
    let n = if cfg!(miri) { 8 } else { 5000 };
    let passes = if cfg!(miri) { 2 } else { 32 };
    thread::scope(|s| {
        for writer in 0..writers {
            let (list, start) = (&list, &start);
            s.spawn(move || {
                start.wait();
                for i in (0..n).rev() {
                    let k = i * writers + writer;
                    assert!(list.insert(k, (k, 0)).is_none());
                    assert_eq!(list.insert(k, (k, 1)), Some(&(k, 0)));
                }
            });
        }
        for _ in 0..readers {
            s.spawn(|| {
                start.wait();
                for i in 0..passes {
                    let mut last = None;
                    for (&key, &(copy, version)) in list.scan(i..writers * n) {
                        assert!(last.is_none_or(|prev| prev < key));
                        assert_eq!(key, copy);
                        assert!(version <= 1);
                        assert!(list.get(&key).unwrap().1 >= version);
                        last = Some(key);
                    }
                    thread::yield_now();
                }
            });
        }
    });
    assert_eq!(list.len(), writers * n);
    assert!(
        list.iter()
            .map(|(&k, &v)| (k, v))
            .eq((0..writers * n).map(|k| (k, (k, 1))))
    );
}

#[test]
fn aligned_revisions_live_until_arena_drop() {
    #[repr(align(256))]
    struct Value(usize, Arc<()>);
    let token = Arc::new(());
    let list = SwmrSkipList::new();
    let n = if cfg!(miri) { 24 } else { 10000 };
    for i in 0..n {
        if let Some(old) = list.insert(0, Value(i, token.clone())) {
            assert_eq!(old.0, i - 1);
            assert!(Arc::ptr_eq(&old.1, &token));
            assert_eq!(std::ptr::from_ref(old).addr() % 256, 0);
        }
    }
    assert!(list.memory_usage() > 4096);
    assert_eq!(Arc::strong_count(&token), n + 1);
    drop(list);
    assert_eq!(Arc::strong_count(&token), 1);
}

#[test]
fn panic_during_drop_still_drains_revisions_and_other_nodes() {
    struct Bomb(bool, Arc<()>);
    impl Drop for Bomb {
        fn drop(&mut self) {
            let _ = &self.1;
            assert!(!self.0, "test panic");
        }
    }
    let token = Arc::new(());
    let list = SwmrSkipList::new();
    for i in 0..3 {
        for j in 0..4 {
            list.insert(i, Bomb(i == 1 && j == 2, token.clone()));
        }
    }
    assert!(std::panic::catch_unwind(|| drop(list)).is_err());
    assert_eq!(Arc::strong_count(&token), 1);
}

#[test]
fn competing_overwrites_return_each_prior_value_once() {
    let list = SwmrSkipList::new();
    let n = if cfg!(miri) { 4 } else { 2000 };
    list.insert(0, 0);
    let start = Barrier::new(4);
    let mut old = thread::scope(|s| {
        let handles: Vec<_> = (0..4)
            .map(|t| {
                let (map, start) = (&list, &start);
                s.spawn(move || {
                    start.wait();
                    (1..=n)
                        .map(|i| *map.insert(0, t * n + i).unwrap())
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    old.push(*list.get(&0).unwrap());
    old.sort_unstable();
    assert!(old.into_iter().eq(0..=4 * n));
    assert_eq!(list.len(), 1);
}

#[test]
fn absent_excluded_start_and_empty_seek() {
    let list = SwmrSkipList::new();
    let mut it = list.iter();
    it.seek_to_key(&3);
    assert!(!it.is_valid());
    list.insert(2, ());
    list.insert(4, ());
    it.seek_to_first();
    assert_eq!(it.key(), Some(&2));
    assert!(list.scan((Excluded(3), Unbounded)).eq([(&4, &())]));
    it.seek_to_key(&5);
    assert!(it.next().is_none());
}

// Each writer visits every key in a different order. For each key, exactly
// one insert must see None. The displaced values and the final value must
// account for every writer exactly once, regardless of scheduling.
fn check_overlapping_writers(
    insert: impl Fn(usize, usize) -> Option<usize> + Sync,
    get: impl Fn(usize) -> Option<usize>,
) {
    const WRITERS: usize = 8;
    let keys = if cfg!(miri) { 4 } else { 1024 };
    let start = Barrier::new(WRITERS);
    let displaced = thread::scope(|scope| {
        let mut handles = Vec::new();
        for id in 0..WRITERS {
            let (insert, start) = (&insert, &start);
            handles.push(scope.spawn(move || {
                let mut seen = vec![None; keys];
                start.wait();
                for i in 0..keys {
                    let k = (i * (2 * id + 1)) % keys;
                    seen[k] = insert(k, k * WRITERS + id);
                }
                seen
            }));
        }
        handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    for k in 0..keys {
        let mut values = displaced
            .iter()
            .filter_map(|row| row[k])
            .collect::<Vec<_>>();
        assert_eq!(values.len(), WRITERS - 1);
        values.push(get(k).unwrap());
        values.sort_unstable();
        assert!(values.into_iter().eq(k * WRITERS..(k + 1) * WRITERS));
    }
}

#[test]
fn eight_writers_share_keys_under_rwlock() {
    let map = RwLockSkipList::new();
    check_overlapping_writers(|k, v| map.insert(k, v), |k| map.get(&k));
    let guard = map.read();
    assert!(guard.iter().map(|(&k, _)| k).eq(0..guard.len()));
}

#[test]
fn eight_writers_share_keys_under_swmr() {
    let map = SwmrSkipList::new();
    check_overlapping_writers(|k, v| map.insert(k, v).copied(), |k| map.get(&k).copied());
    assert!(map.iter().map(|(&k, _)| k).eq(0..map.len()));
}

#[test]
fn eight_writers_share_keys_without_locks() {
    let map = mini_skiplist::LockFreeSkipList::new();
    check_overlapping_writers(|k, v| map.insert(k, v).copied(), |k| map.get(&k).copied());
    assert!(map.iter().map(|(&k, _)| k).eq(0..map.len()));
}
