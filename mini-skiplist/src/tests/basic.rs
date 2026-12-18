use crate::*;

#[test]
fn empty_head_needs_no_sentinel_key() {
    struct Key;
    let list = SkipList::<Key, String>::default();
    assert!(list.is_empty());
    assert_eq!(list.len(), 0);
    assert_eq!(list.height(), 0);
    assert!(list.first_key_value().is_none());
    assert!(list.head.iter().all(Option::is_none));
}

#[test]
fn singleton_links_every_occupied_level_to_index_zero() {
    let list = SkipList::singleton(42, "answer");
    let node = &list.nodes[0];
    let height = node.next.len();
    assert!((1..=MAX_HEIGHT).contains(&height));
    assert_eq!(list.height(), height);
    assert_eq!(list.len(), 1);
    assert!(!list.is_empty());
    assert_eq!(list.first_key_value(), Some((&42, &"answer")));
    assert!(node.next.iter().all(Option::is_none));
    assert!(list.head[..height].iter().all(|&link| link == Some(0)));
    assert!(list.head[height..].iter().all(Option::is_none));
}

#[test]
fn height_counts_promotions_and_is_capped() {
    assert_eq!(height_from_bits(0b1011), 1);
    assert_eq!(height_from_bits(0b1010), 2);
    assert_eq!(height_from_bits(0b1000), 4);
    assert_eq!(height_from_bits(0), MAX_HEIGHT);
    assert_eq!(height_from_bits(1 << 31), MAX_HEIGHT);
}

#[test]
fn half_the_bit_patterns_reach_each_next_level() {
    // Enumerate all relevant low bits to avoid a statistical test.
    let patterns = 1_u32 << (MAX_HEIGHT - 1);
    let mut counts = [0; MAX_HEIGHT];
    for bits in 0..patterns {
        counts[height_from_bits(bits) - 1] += 1;
    }
    for level in 0..MAX_HEIGHT {
        assert_eq!(counts[level..].iter().sum::<u32>(), patterns >> level);
    }
}

#[test]
fn insert_at_head_middle_and_tail() {
    let mut list = SkipList::new();
    assert_eq!(list.get(&20), None);
    for key in [20, 10, 40, 30] {
        assert_eq!(list.insert(key, key * 2), None);
    }
    assert_eq!(list.first_key_value(), Some((&10, &20)));
    for key in [10, 20, 30, 40] {
        assert_eq!(list.get(&key), Some(&(key * 2)));
    }
    for key in [0, 25, 50] {
        assert_eq!(list.get(&key), None);
    }
}

#[test]
fn overwrite_preserves_node_and_links() {
    let mut list = SkipList::singleton(20, String::from("old"));
    list.insert(10, String::new());
    list.insert(30, String::new());
    let head = list.head;
    let links = list.nodes[0].next.clone();
    assert_eq!(list.insert(20, String::from("new")).as_deref(), Some("old"));
    assert_eq!(list.get(&20).map(String::as_str), Some("new"));
    assert_eq!(list.len(), 3);
    assert_eq!(list.head, head);
    assert_eq!(list.nodes[0].next, links);
}

#[test]
fn predecessors_stop_before_equal_keys_on_every_level() {
    // Level 2: 10 -> 40
    // Level 1: 10 -> 20 -> 40
    // Level 0: 10 -> 20 -> 30 -> 40
    let mut list = SkipList::new();
    list.head[..3].fill(Some(0));
    for (key, next) in [
        (10, vec![Some(1), Some(1), Some(3)]),
        (20, vec![Some(2), Some(3)]),
        (30, vec![Some(3)]),
        (40, vec![None; 3]),
    ] {
        list.nodes.push(Node {
            key,
            value: (),
            next: next.into(),
        });
    }
    assert_eq!(list.find_predecessors(&10), [None; MAX_HEIGHT]);
    assert_eq!(
        &list.find_predecessors(&40)[..3],
        &[Some(2), Some(1), Some(0)]
    );
    assert_eq!(&list.find_predecessors(&41)[..3], &[Some(3); 3]);
}

#[test]
fn random_inserts_match_btree_map_and_keep_all_levels_sorted() {
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use std::collections::BTreeMap;

    let mut rng = StdRng::seed_from_u64(42);
    let mut list = SkipList::new();
    let mut reference = BTreeMap::new();
    for value in 0..50_000 {
        let key = rng.random::<u16>();
        assert_eq!(list.insert(key, value), reference.insert(key, value));
    }
    assert_eq!(list.len(), reference.len());
    assert_eq!(list.first_key_value(), reference.first_key_value());
    for key in 0..=u16::MAX {
        assert_eq!(list.get(&key), reference.get(&key), "key {key}");
    }

    // Each level must contain exactly the nodes tall enough to reach it.
    let mut ordered: Vec<_> = (0..list.len()).collect();
    ordered.sort_unstable_by_key(|&i| list.nodes[i].key);
    for level in 0..MAX_HEIGHT {
        let mut link = list.head[level];
        for &i in &ordered {
            if list.nodes[i].next.len() > level {
                assert_eq!(link, Some(i), "level {level}");
                link = list.nodes[i].next[level];
            }
        }
        assert_eq!(link, None);
    }
}
