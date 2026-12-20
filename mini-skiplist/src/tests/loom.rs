use crate::concurrent::SwmrSkipList;
use loom::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    thread,
};

// A relaxed payload write must become visible via the map's publication edge.
fn payload(n: usize) -> AtomicUsize {
    let value = AtomicUsize::new(0);
    value.store(n, Relaxed);
    value
}

#[test]
fn publishing_a_middle_node_preserves_the_successor() {
    loom::model(|| {
        let list = Arc::new(SwmrSkipList::new());
        list.insert(3, payload(3));
        let writer = list.clone();
        let join = thread::spawn(move || {
            writer.insert(2, payload(2));
        });
        let mut it = list.iter();
        it.seek_to_key(&2);
        let (&k, v) = it.next().unwrap();
        assert_eq!(v.load(Relaxed), k);
        if k == 2 {
            assert_eq!(it.next().unwrap().0, &3);
        } else {
            assert_eq!(k, 3);
        }
        assert!(it.next().is_none());
        join.join().unwrap();
        assert_eq!(list.get(&2).unwrap().load(Relaxed), 2);
    });
}

#[test]
fn overwrites_publish_complete_values() {
    loom::model(|| {
        let list = Arc::new(SwmrSkipList::new());
        list.insert(0, payload(1));
        let writer = list.clone();
        let join = thread::spawn(move || {
            assert_eq!(writer.insert(0, payload(2)).unwrap().load(Relaxed), 1);
        });
        let saved = list.get(&0).unwrap();
        let seen = saved.load(Relaxed);
        assert!(matches!(seen, 1 | 2));
        join.join().unwrap();
        assert_eq!(saved.load(Relaxed), seen);
        assert_eq!(list.get(&0).unwrap().load(Relaxed), 2);
    });
}

#[test]
fn two_writers_cannot_lose_a_key() {
    loom::model(|| {
        let list = Arc::new(SwmrSkipList::new());
        let writer = list.clone();
        let join = thread::spawn(move || {
            writer.insert(1, 1);
        });
        list.insert(2, 2);
        join.join().unwrap();
        assert_eq!(list.len(), 2);
        assert!(list.iter().eq([(&1, &1), (&2, &2)]));
    });
}

#[test]
fn racing_first_inserts_have_one_winner_and_one_overwrite() {
    loom::model(|| {
        let list = Arc::new(SwmrSkipList::new());
        let writer = list.clone();
        let join = thread::spawn(move || writer.insert(7, 11).copied());
        let second = list.insert(7, 22).copied();
        let first = join.join().unwrap();
        let current = list.get(&7).copied();
        assert!(matches!(
            (first, second, current),
            (None, Some(11), Some(22)) | (Some(22), None, Some(11))
        ));
        assert_eq!(list.len(), 1);
        assert_eq!(list.iter().count(), 1);
    });
}
