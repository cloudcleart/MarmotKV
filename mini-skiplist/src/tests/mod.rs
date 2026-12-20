#![forbid(unsafe_code)]

mod basic;
mod iterator;
mod node;
mod remove;
mod scan;

fn assert_levels<K: Ord + std::fmt::Debug, V>(
    list: &crate::SkipList<K, V>,
    reference: &std::collections::BTreeMap<K, V>,
) {
    let mut links = list.head;
    for key in reference.keys() {
        let ptr = links[0].unwrap();
        assert_eq!(&list.node(ptr).key, key);
        for (link, &next) in links.iter_mut().zip(list.links(ptr)) {
            assert_eq!(*link, Some(ptr));
            *link = next;
        }
    }
    assert_eq!(links, [None; crate::MAX_HEIGHT]);
}

#[cfg(loom)]
mod loom;
