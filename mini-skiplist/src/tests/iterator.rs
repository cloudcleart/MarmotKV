use crate::SkipList;

#[test]
fn empty_cursor_stays_invalid_after_seeks() {
    let list = SkipList::<i32, i32>::new();
    let mut iter = list.iter();
    assert!(!iter.is_valid());
    iter.seek_to_first();
    assert_eq!(iter.next(), None);
    iter.seek_to_key(&5);
    assert_eq!(iter.key(), None);
    assert_eq!(iter.value(), None);
    assert_eq!(iter.next(), None);
}

#[test]
fn singleton_can_restart_without_ord_or_clone() {
    struct Key;
    let list = SkipList::singleton(Key, 42);
    let mut iter = list.iter();
    assert!(iter.is_valid());
    assert_eq!(iter.next().unwrap().1, &42);
    assert!(!iter.is_valid());
    assert!(iter.next().is_none());
    iter.seek_to_first();
    assert_eq!(iter.value(), Some(&42));
}

#[test]
fn seek_peeks_then_yields_the_same_entry() {
    let mut list = SkipList::new();
    for key in [30, 10, 40, 20] {
        list.insert(key, key * 2);
    }
    let mut iter = list.iter();
    iter.seek_to_key(&25);
    assert_eq!(iter.key(), Some(&30));
    assert_eq!(iter.value(), Some(&60));
    assert_eq!(iter.next(), Some((&30, &60)));
    assert_eq!(iter.key(), Some(&40));
    iter.seek_to_key(&20);
    assert_eq!(iter.next(), Some((&20, &40)));
    iter.seek_to_key(&41);
    assert!(!iter.is_valid());
    assert_eq!(iter.next(), None);
    iter.seek_to_key(&0);
    assert_eq!(iter.key(), Some(&10));
}

#[test]
fn ordered_iteration_and_seek_suffixes_match_btree_map() {
    use std::collections::BTreeMap;
    let mut list = SkipList::new();
    let mut reference = BTreeMap::new();
    let count = if cfg!(miri) { 12 } else { 500 };
    for value in 0..count {
        let key = 2 * ((value * 37) % 127);
        list.insert(key, value);
        reference.insert(key, value);
    }
    assert!(list.iter().eq(reference.iter()));
    let mut iter = list.iter();
    let step = if cfg!(miri) { 16 } else { 1 };
    for target in (-1..=254).step_by(step) {
        iter.seek_to_key(&target);
        assert!(
            iter.by_ref().eq(reference.range(target..)),
            "target {target}"
        );
    }
    iter.seek_to_first();
    assert!(iter.eq(reference.iter()));
}
