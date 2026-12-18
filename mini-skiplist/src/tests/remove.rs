use crate::{MAX_HEIGHT, Node, SkipList};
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
fn moving_the_successor_repairs_links_and_shrinks_height() {
    // Physical order: 10, 20, 40, 30. Only 20 reaches the highest level.
    let mut list = SkipList::new();
    list.head[..3].copy_from_slice(&[Some(0), Some(1), Some(1)]);
    for (key, next) in [
        (10, vec![Some(1)]),
        (20, vec![Some(3), Some(3), None]),
        (40, vec![None, None]),
        (30, vec![Some(2), Some(2)]),
    ] {
        list.nodes.push(Node {
            key,
            value: key,
            next: next.into(),
        });
    }
    assert_eq!(list.remove(&20), Some(20));
    assert_eq!(list.height(), 2);
    assert_eq!(&list.head[..3], &[Some(0), Some(1), None]);
    assert_eq!(list.nodes[0].next[0], Some(1));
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
            let mut links = list.head;
            for key in reference.keys() {
                let index = links[0].unwrap();
                let node = &list.nodes[index];
                assert_eq!(&node.key, key);
                for (link, &next) in links.iter_mut().zip(&node.next) {
                    assert_eq!(*link, Some(index));
                    *link = next;
                }
            }
            assert_eq!(links, [None; MAX_HEIGHT]);
        }
    }
}
