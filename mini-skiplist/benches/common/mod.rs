use rand::{SeedableRng, rngs::StdRng, seq::SliceRandom};

pub const SIZES: [usize; 3] = [10_000, 100_000, 1_000_000];
pub const RUNS: usize = 5;

pub fn keys(n: usize, seed: u64) -> Vec<u64> {
    let mut keys: Vec<_> = (0..n as u64).collect();
    keys.shuffle(&mut StdRng::seed_from_u64(seed));
    keys
}
