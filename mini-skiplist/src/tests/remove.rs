use crate::SkipList;
use std::collections::BTreeMap;

#[test]
fn missing_keys_and_repeated_removal() {
    let mut list = SkipList::new();
    assert_eq!(list.remove(&10), None);
    list.insert(10, String::from("old"));
    list.insert(10, String::from("new"));
    assert_eq!(list.remove(&9), None);
    assert_eq!(list.remove(&11), None);
    assert_eq!(list.remove(&10).as_deref(), Some("new"));
    assert_eq!(list.remove(&10), None);
    assert!(list.is_empty());
    assert_eq!(list.height(), 0);
    assert_eq!(list.first_key_value(), None);
    list.insert(10, String::from("again"));
    assert_eq!(list.get(&10).map(String::as_str), Some("again"));
}

#[test]
fn unlinking_the_tallest_node_preserves_other_addresses() {
    let mut list = SkipList::new();
    for (key, height) in [(10, 1), (20, 3), (40, 2), (30, 2)] {
        let prev = list.find_predecessors(&key);
        list.splice(key, key, height, &prev);
    }
    let next = list.lower_bound(&30);
    let bytes = list.memory_usage();
    assert_eq!(list.remove(&20), Some(20));
    assert_eq!(list.height(), 2);
    assert_eq!(list.head[1], next);
    assert_eq!(list.links(list.head[0].unwrap())[0], next);
    assert_eq!(list.memory_usage(), bytes);
    assert_eq!(list.get(&30), Some(&30));
    assert_eq!(list.remove(&40), Some(40));
    assert_eq!(list.remove(&10), Some(10));
    assert_eq!(list.first_key_value(), Some((&30, &30)));
    assert_eq!(list.remove(&30), Some(30));
    assert!(list.head.iter().all(Option::is_none));
}

#[test]
fn mixed_updates_match_btree_map_on_every_level() {
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    let mut rng = StdRng::seed_from_u64(42);
    let mut list = SkipList::new();
    let mut reference = BTreeMap::new();
    let count = if cfg!(miri) { 100 } else { 10_000 };
    for value in 0..count {
        let key = rng.random::<u8>();
        // Keep overwrites and removals frequent even on the short Miri run.
        let key = if cfg!(miri) { 48 + key % 16 } else { key };
        if rng.random::<bool>() {
            assert_eq!(list.insert(key, value), reference.insert(key, value));
        } else {
            assert_eq!(list.remove(&key), reference.remove(&key));
        }
        assert_eq!(list.len(), reference.len());
        assert_eq!(list.get(&key), reference.get(&key));
        if value % 100 == 99 {
            assert!(list.iter().eq(reference.iter()));
            assert!(list.scan(50..=150).eq(reference.range(50..=150)));
            super::assert_levels(&list, &reference);
        }
    }
}

#[test]
fn inconsistent_order_cannot_partially_unlink_a_node() {
    use std::{
        cell::Cell,
        cmp::Ordering,
        panic::{AssertUnwindSafe, catch_unwind},
    };

    // The first comparison stops before 1 on level one. On level zero
    // the same comparison advances to 2. Both nodes have height two.
    #[derive(Debug)]
    struct Key(i32, Cell<bool>);
    impl PartialEq for Key {
        fn eq(&self, other: &Self) -> bool {
            self.0 == other.0
        }
    }
    impl Eq for Key {}
    impl PartialOrd for Key {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }
    impl Ord for Key {
        fn cmp(&self, other: &Self) -> Ordering {
            if other.1.replace(false) {
                Ordering::Greater
            } else {
                self.0.cmp(&other.0)
            }
        }
    }

    let mut list = SkipList::new();
    for n in [1, 2] {
        let key = Key(n, Cell::new(false));
        let prev = list.find_predecessors(&key);
        list.splice(key, n, 2, &prev);
    }
    let target = Key(2, Cell::new(true));
    let result = catch_unwind(AssertUnwindSafe(|| list.remove(&target)));
    assert!(result.is_err());
    assert_eq!(list.len(), 2);
    assert!(list.iter().map(|(_, &v)| v).eq([1, 2]));
    assert_eq!(list.remove(&target), Some(2));
    assert_eq!(list.remove(&Key(1, Cell::new(false))), Some(1));
    assert!(list.is_empty());
}
