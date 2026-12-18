mod common;

use mini_skiplist::SkipList;
use std::{hint::black_box, time::Instant};

fn measure(keys: &[u64], queries: &[u64], order: &str, run: usize) {
    let mut list = SkipList::new();
    let start = Instant::now();
    for &key in keys {
        black_box(list.insert(key, key + 1));
    }
    let insert = start.elapsed().as_nanos();
    let n = keys.len();
    assert_eq!(list.len(), n);

    let start = Instant::now();
    let mut sum = 0u64;
    for key in queries {
        sum += *list.get(key).unwrap();
    }
    let get = start.elapsed().as_nanos();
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
        println!("{n},{order},{run},{insert},{get},{iter},{drop_ns}");
    }
}

fn main() {
    println!("n,order,run,insert_ns,get_ns,iter_ns,drop_ns");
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
