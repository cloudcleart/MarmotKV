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
    for value in 0..10_000 {
        let key = rng.random::<u8>();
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
