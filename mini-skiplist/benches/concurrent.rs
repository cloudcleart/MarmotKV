//! Fixed total writes across writer counts. Preload and thread creation are untimed.
use crossbeam_skiplist::SkipMap;
use mini_skiplist::LockFreeSkipList;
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
impl Map for LockFreeSkipList<u64, u64> {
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

struct Metrics {
    elapsed_ns: u128,
    writer_ns: u128,
    avg_ns: f64,
    p99_ns: u32,
    read_avg_ns: f64,
    read_p99_ns: u32,
    write_avg_ns: f64,
    write_p99_ns: u32,
}

fn summarize_samples(samples: &mut [u32]) -> (f64, u32) {
    if samples.is_empty() {
        return (0.0, 0);
    }
    let total: u64 = samples.iter().map(|&x| u64::from(x)).sum();
    let avg = total as f64 / samples.len() as f64;
    let idx = (samples.len() * 99).div_ceil(100).saturating_sub(1);
    let p99 = *samples.select_nth_unstable(idx).1;
    (avg, p99)
}

fn measure(
    map: impl Map,
    keys: &[u64],
    queries: &[Vec<u64>],
    writes: &[(u64, u64)],
    writers: usize,
) -> Metrics {
    {
        for &k in keys {
            map.put(k, k + 1);
        }
    }
    let expected = keys.len() as u64 * (keys.len() as u64 + 1) / 2;
    assert_eq!(writers == 0, writes.is_empty());
    assert_eq!(writes.len() % writers.max(1), 0);
    let group = Barrier::new(1 + queries.len() + writers);
    let batch = writes.len().div_ceil(writers.max(1)).max(1);
    let (elapsed_ns, writer_ns, mut read_samples, mut write_samples) = thread::scope(|s| {
        let map = &map;
        let mut readers = Vec::new();
        for q in queries {
            let group = &group;
            readers.push(s.spawn(move || {
                let mut lat = Vec::with_capacity(q.len());
                group.wait();
                group.wait();
                let mut sum = 0u64;
                let mut prev = Instant::now();
                for k in q {
                    sum += map.lookup(k);
                    let now = Instant::now();
                    lat.push(now.duration_since(prev).as_nanos().min(u32::MAX as u128) as u32);
                    prev = now;
                }
                let end = prev;
                assert_eq!(sum, expected);
                (end, lat)
            }));
        }
        let mut handles = Vec::new();
        for chunk in writes.chunks(batch) {
            let group = &group;
            handles.push(s.spawn(move || {
                let mut lat = Vec::with_capacity(chunk.len());
                group.wait();
                group.wait();
                let mut prev = Instant::now();
                for &(k, v) in chunk {
                    map.put(k, v);
                    let now = Instant::now();
                    lat.push(now.duration_since(prev).as_nanos().min(u32::MAX as u128) as u32);
                    prev = now;
                }
                (prev, lat)
            }));
        }
        group.wait();
        let start = Instant::now();
        group.wait();
        let mut last_write = start;
        let mut write_samples = Vec::with_capacity(writes.len());
        for h in handles {
            let (end, lat) = h.join().unwrap();
            last_write = last_write.max(end);
            write_samples.extend(lat);
        }
        let mut last = last_write;
        let mut read_samples = Vec::with_capacity(queries.iter().map(Vec::len).sum());
        for h in readers {
            let (end, lat) = h.join().unwrap();
            last = last.max(end);
            read_samples.extend(lat);
        }
        (
            (last - start).as_nanos(),
            (last_write - start).as_nanos(),
            read_samples,
            write_samples,
        )
    });
    if !writes.is_empty() && writes.iter().all(|&(k, _)| k == 0) {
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
    let (read_avg_ns, read_p99_ns) = summarize_samples(&mut read_samples);
    let (write_avg_ns, write_p99_ns) = summarize_samples(&mut write_samples);
    let (avg_ns, p99_ns) = if read_samples.is_empty() {
        (write_avg_ns, write_p99_ns)
    } else if write_samples.is_empty() {
        (read_avg_ns, read_p99_ns)
    } else {
        read_samples.extend(write_samples);
        summarize_samples(&mut read_samples)
    };
    Metrics {
        elapsed_ns,
        writer_ns,
        avg_ns,
        p99_ns,
        read_avg_ns,
        read_p99_ns,
        write_avg_ns,
        write_p99_ns,
    }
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
    // Update each existing key exactly once in a new random order.
    let mut updates: Vec<_> = (0..n).map(|k| (k, k + n)).collect();
    updates.shuffle(&mut rng);
    let hot: Vec<_> = (1..=n).map(|v| (0, v)).collect();
    println!(
        "map,keys,workload,readers,writers,writes,run,elapsed_ns,writer_ns,avg_ns,p99_ns,read_avg_ns,read_p99_ns,write_avg_ns,write_p99_ns"
    );
    for (workload, readers, writes, counts) in [
        ("read", 1, &[][..], &[0][..]),
        ("read", 4, &[][..], &[0][..]),
        ("mixed", 4, &unique[..], &[1, 2, 4, 8][..]),
        ("insert", 0, &unique[..], &[1, 2, 4, 8][..]),
        ("update", 0, &updates[..], &[1, 2, 4, 8][..]),
        ("overwrite", 0, &hot[..], &[1, 2, 4, 8][..]),
    ] {
        let q = &queries[..readers];
        for &writers in counts {
            let mut variants = ["rwlock", "swmr", "lock_free", "crossbeam"];
            for run in 0..=runs {
                variants.rotate_left(1);
                for name in variants {
                    let m = match name {
                        "rwlock" => measure(RwLockSkipList::new(), &keys, q, writes, writers),
                        "swmr" => measure(SwmrSkipList::new(), &keys, q, writes, writers),
                        "lock_free" => measure(LockFreeSkipList::new(), &keys, q, writes, writers),
                        _ => measure(SkipMap::new(), &keys, q, writes, writers),
                    };
                    if run != 0 {
                        println!(
                            "{name},{n},{workload},{readers},{writers},{},{run},{},{},{:.1},{},{:.1},{},{:.1},{}",
                            writes.len(),
                            m.elapsed_ns,
                            m.writer_ns,
                            m.avg_ns,
                            m.p99_ns,
                            m.read_avg_ns,
                            m.read_p99_ns,
                            m.write_avg_ns,
                            m.write_p99_ns,
                        );
                    }
                }
            }
        }
    }
}
