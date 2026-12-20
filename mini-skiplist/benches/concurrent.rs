//! Fixed total writes across writer counts. Preload and thread creation are untimed.
use crossbeam_skiplist::SkipMap;
use mini_skiplist::concurrent::{RwLockSkipList, SwmrSkipList};
use rand::{SeedableRng, rngs::StdRng, seq::SliceRandom};
use std::{sync::Barrier, thread, time::Instant};

trait Map: Sync {
    fn put(&self, key: u64, value: u64);
    fn lookup(&self, key: &u64) -> u64;
}

impl Map for RwLockSkipList<u64, u64> {
    fn put(&self, key: u64, value: u64) {
        self.insert(key, value);
    }
    fn lookup(&self, key: &u64) -> u64 {
        self.get(key).unwrap()
    }
}
impl Map for SwmrSkipList<u64, u64> {
    fn put(&self, key: u64, value: u64) {
        self.insert(key, value);
    }
    fn lookup(&self, key: &u64) -> u64 {
        *self.get(key).unwrap()
    }
}
impl Map for SkipMap<u64, u64> {
    fn put(&self, key: u64, value: u64) {
        self.insert(key, value);
    }
    fn lookup(&self, key: &u64) -> u64 {
        *self.get(key).unwrap().value()
    }
}

fn measure(
    map: impl Map,
    keys: &[u64],
    queries: &[Vec<u64>],
    writes: &[(u64, u64)],
    writers: usize,
) -> (u128, u128) {
    for &k in keys {
        map.put(k, k + 1);
    }
    let expected = keys.len() as u64 * (keys.len() as u64 + 1) / 2;
    assert_eq!(writers == 0, writes.is_empty());
    assert_eq!(writes.len() % writers.max(1), 0);
    let group = Barrier::new(1 + queries.len() + writers);
    let batch = writes.len().div_ceil(writers.max(1)).max(1);
    let times = thread::scope(|s| {
        let map = &map;
        let mut readers = Vec::new();
        for q in queries {
            readers.push(s.spawn(|| {
                group.wait();
                group.wait();
                let sum = q.iter().map(|k| map.lookup(k)).sum::<u64>();
                let end = Instant::now();
                assert_eq!(sum, expected);
                end
            }));
        }
        let mut handles = Vec::new();
        for chunk in writes.chunks(batch) {
            let group = &group;
            handles.push(s.spawn(move || {
                group.wait();
                group.wait();
                for &(k, v) in chunk {
                    map.put(k, v);
                }
                Instant::now()
            }));
        }
        group.wait();
        let start = Instant::now();
        group.wait();
        let last_write = handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .max()
            .unwrap_or(start);
        let last = readers
            .into_iter()
            .map(|h| h.join().unwrap())
            .max()
            .unwrap_or(start)
            .max(last_write);
        ((last - start).as_nanos(), (last_write - start).as_nanos())
    });
    if writes.first().is_some_and(|&(k, _)| k == 0) {
        // The final update must be one writer's last operation.
        let last = map.lookup(&0);
        assert!(
            writes
                .chunks(batch)
                .any(|chunk| chunk.last().unwrap().1 == last)
        );
    } else {
        for &(k, v) in writes {
            assert_eq!(map.lookup(&k), v);
        }
    }
    times
}

fn main() {
    let (n, runs) = if cfg!(debug_assertions) {
        (1000, 1)
    } else {
        (100_000, 5)
    };
    let mut rng = StdRng::seed_from_u64(42);
    let mut keys: Vec<_> = (0..n).collect();
    keys.shuffle(&mut rng);
    let queries: Vec<_> = (0..4)
        .map(|_| {
            let mut q = keys.clone();
            q.shuffle(&mut rng);
            q
        })
        .collect();
    let mut unique: Vec<_> = (n..2 * n).map(|k| (k, k + 1)).collect();
    unique.shuffle(&mut rng);
    let hot: Vec<_> = (1..=n).map(|v| (0, v)).collect();
    println!("map,keys,workload,readers,writers,writes,run,elapsed_ns,writer_ns");
    for (workload, readers, writes, counts) in [
        ("read", 1, &[][..], &[0][..]),
        ("read", 4, &[][..], &[0][..]),
        ("mixed", 4, &unique[..], &[1, 2, 4, 8][..]),
        ("insert", 0, &unique[..], &[1, 2, 4, 8][..]),
        ("overwrite", 0, &hot[..], &[1, 2, 4, 8][..]),
    ] {
        let q = &queries[..readers];
        for &writers in counts {
            let mut variants = ["rwlock", "swmr", "crossbeam"];
            for run in 0..=runs {
                variants.rotate_left(1);
                for name in variants {
                    let (elapsed, writer_ns) = match name {
                        "rwlock" => measure(RwLockSkipList::new(), &keys, q, writes, writers),
                        "swmr" => measure(SwmrSkipList::new(), &keys, q, writes, writers),
                        _ => measure(SkipMap::new(), &keys, q, writes, writers),
                    };
                    if run != 0 {
                        println!(
                            "{name},{n},{workload},{readers},{writers},{},{run},{elapsed},{writer_ns}",
                            writes.len()
                        );
                    }
                }
            }
        }
    }
}
