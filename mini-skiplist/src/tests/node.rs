use crate::{MAX_HEIGHT, SkipList, SkipListIterator};
use std::rc::Rc;

#[test]
fn over_aligned_values_survive_growth_and_moves() {
    #[repr(align(256))]
    struct Aligned(u64);
    let mut list = SkipList::new();
    for k in 0..128 {
        let prev = list.find_predecessors(&k);
        list.splice(k, Aligned(k), k as usize % MAX_HEIGHT + 1, &prev);
    }
    assert!(list.memory_usage() > 4096);
    let mut moved = list;
    for k in (0..128).step_by(2) {
        assert_eq!(moved.remove(&k).unwrap().0, k);
        moved.insert(k, Aligned(k));
    }
    for (k, value) in moved.scan(2..127) {
        assert_eq!(*k, value.0);
        assert_eq!(std::ptr::from_ref(value).addr() % 256, 0);
    }
}

#[test]
fn keys_and_values_drop_exactly_once() {
    let key = Rc::new(1);
    let value = Rc::new(String::from("value"));
    let mut list = SkipList::singleton(key.clone(), value.clone());
    let old = list.insert(key.clone(), value.clone()).unwrap();
    assert_eq!(Rc::strong_count(&key), 2);
    assert_eq!(Rc::strong_count(&value), 3);
    drop(old);
    let removed = list.remove(&key).unwrap();
    assert_eq!(Rc::strong_count(&key), 1);
    assert_eq!(Rc::strong_count(&value), 2);
    list.insert(key.clone(), value.clone());
    drop(list);
    assert_eq!(Rc::strong_count(&key), 1);
    assert_eq!(Rc::strong_count(&value), 2);
    drop(removed);
    assert_eq!(Rc::strong_count(&value), 1);
}

#[test]
fn zero_sized_entries_and_thread_traits() {
    fn send_sync<T: Send + Sync>() {}
    send_sync::<SkipList<String, String>>();
    send_sync::<SkipListIterator<'static, String, String>>();
    let mut list = SkipList::singleton((), ());
    assert_eq!(list.insert((), ()), Some(()));
    assert_eq!(list.remove(&()), Some(()));
    assert!(list.is_empty());
}

#[test]
fn drop_guard_finishes_after_one_destructor_panics() {
    struct Bomb(bool, Rc<()>);
    impl Drop for Bomb {
        fn drop(&mut self) {
            let _ = &self.1;
            assert!(!self.0, "test panic");
        }
    }
    let token = Rc::new(());
    let mut list = SkipList::new();
    for k in 0..4 {
        list.insert(k, Bomb(k == 1, token.clone()));
    }
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(list)));
    assert!(result.is_err());
    assert_eq!(Rc::strong_count(&token), 1);
}

#[test]
fn large_nodes_use_dedicated_blocks_and_survive_removal() {
    let mut list = SkipList::new();
    list.insert(3, [3u8; 5000]);
    list.insert(1, [1; 5000]);
    list.insert(2, [2; 5000]);
    assert!(list.memory_usage() >= 15000);
    assert_eq!(list.remove(&2).unwrap(), [2; 5000]);
    assert_eq!(list.get(&1).unwrap(), &[1; 5000]);
    assert_eq!(list.get(&3).unwrap(), &[3; 5000]);
}

#[test]
fn optional_link_is_one_word_without_payload_trait_bounds() {
    use crate::Link;
    struct Payload;
    fn copy_eq<T: Copy + Eq>() {}
    copy_eq::<Link<Payload, Payload>>();
    assert_eq!(size_of::<Link<Payload, Payload>>(), size_of::<usize>());
}

#[test]
fn removal_finishes_before_the_key_destructor_runs() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    #[derive(PartialEq, Eq, PartialOrd, Ord)]
    struct Key(i32);
    impl Drop for Key {
        fn drop(&mut self) {
            assert_ne!(self.0, 2, "removed key");
        }
    }

    let value = Rc::new(());
    let mut list = SkipList::new();
    for key in 1..=3 {
        list.insert(Key(key), value.clone());
    }
    // Only the stored key should panic. Avoid a second panic on the query.
    let query = std::mem::ManuallyDrop::new(Key(2));
    let result = catch_unwind(AssertUnwindSafe(|| list.remove(&query)));
    assert!(result.is_err());
    assert_eq!(list.len(), 2);
    assert_eq!(Rc::strong_count(&value), 3);
    assert!(list.get(&query).is_none());
    assert!(list.iter().map(|(key, _)| key.0).eq([1, 3]));
    drop(list);
    assert_eq!(Rc::strong_count(&value), 1);
}
