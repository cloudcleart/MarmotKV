mod common;

use mini_skiplist::SkipList;
use std::{hint::black_box, time::Instant};

fn p99(samples: &mut [u32]) -> u32 {
    if samples.is_empty() {
        return 0;
    }
    let idx = (samples.len() * 99).div_ceil(100).saturating_sub(1);
    *samples.select_nth_unstable(idx).1
}

fn measure(keys: &[u64], queries: &[u64], order: &str, run: usize) {
    let n = keys.len();
    let mut samples = Vec::with_capacity(n);
    let mut list = SkipList::new();
    let start = Instant::now();
    let mut prev = start;
    for &key in keys {
        black_box(list.insert(key, key + 1));
        let now = Instant::now();
        samples.push(now.duration_since(prev).as_nanos().min(u32::MAX as u128) as u32);
        prev = now;
    }
    let insert = prev.duration_since(start).as_nanos();
    let insert_p99 = p99(&mut samples);
    assert_eq!(list.len(), n);

    samples.clear();
    let mut sum = 0u64;
    let start = Instant::now();
    let mut prev = start;
    for key in queries {
        sum += *list.get(key).unwrap();
        let now = Instant::now();
        samples.push(now.duration_since(prev).as_nanos().min(u32::MAX as u128) as u32);
        prev = now;
    }
    let get = prev.duration_since(start).as_nanos();
    let get_p99 = p99(&mut samples);
    let expected = n as u64 * (n as u64 + 1) / 2;
    assert_eq!(sum, expected);

    let start = Instant::now();
    let sum: u64 = list.iter().map(|(_, value)| *value).sum();
    let iter = start.elapsed().as_nanos();
    assert_eq!(sum, expected);

    let start = Instant::now();
    drop(list);
    let drop_ns = start.elapsed().as_nanos();
    if run > 0 {
        println!("{n},{order},{run},{insert},{insert_p99},{get},{get_p99},{iter},{drop_ns}");
    }
}

fn main() {
    println!("n,order,run,insert_ns,insert_p99_ns,get_ns,get_p99_ns,iter_ns,drop_ns");
    for n in common::SIZES {
        let sorted: Vec<_> = (0..n as u64).collect();
        let shuffled = common::keys(n, 42);
        let queries = common::keys(n, 43);
        for run in 0..=common::RUNS {
            let mut cases = [(&sorted, "sorted"), (&shuffled, "random")];
            if run % 2 == 1 {
                cases.reverse();
            }
            for (keys, order) in cases {
                measure(keys, &queries, order, run);
            }
        }
    }
}
