use std::collections::BTreeMap;
use std::ops::Bound::*;

use crate::SkipList;

#[test]
fn standard_range_syntax() {
    let mut list = SkipList::new();
    for key in [40, 10, 30, 20, 50] {
        list.insert(key, key * 2);
    }
    let key = |(&k, _): (&i32, &i32)| k;
    assert!(list.scan(20..40).map(key).eq([20, 30]));
    assert!(list.scan(20..=40).map(key).eq([20, 30, 40]));
    assert!(list.scan(..40).map(key).eq([10, 20, 30]));
    assert!(list.scan(..=40).map(key).eq([10, 20, 30, 40]));
    assert!(list.scan(30..).map(key).eq([30, 40, 50]));
    assert!(list.scan(..).eq(list.iter()));
}

#[test]
fn valid_bound_pairs_match_btree_map() {
    let mut list = SkipList::new();
    let mut reference = BTreeMap::new();
    let mut bounds = vec![Unbounded];
    for key in 0..=6 {
        bounds.extend([Included(key), Excluded(key)]);
    }
    // Repeat the checks on an empty list, a singleton and larger lists.
    for value in [3, 1, 5, 3] {
        for &start in &bounds {
            for &end in &bounds {
                match (start, end) {
                    (Excluded(a), Excluded(b)) if a == b => continue,
                    (Included(a) | Excluded(a), Included(b) | Excluded(b)) if a > b => continue,
                    _ => {}
                }
                let range = (start, end);
                let mut scan = list.scan(range);
                assert!(scan.by_ref().eq(reference.range(range)), "{range:?}");
                assert_eq!(scan.next(), None);
            }
        }
        list.insert(value, value * 10);
        reference.insert(value, value * 10);
    }
}

#[test]
#[should_panic(expected = "range start exceeds end")]
fn reversed_bounds_are_invalid() {
    let list = SkipList::singleton(2, ());
    let _ = list.scan((Included(3), Excluded(1)));
}

#[test]
#[should_panic(expected = "both bounds exclude the same key")]
fn equal_excluded_bounds_are_invalid() {
    let list = SkipList::singleton(2, ());
    let _ = list.scan((Excluded(2), Excluded(2)));
}
