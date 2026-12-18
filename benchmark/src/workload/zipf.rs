use rand::RngExt;
use rand_chacha::ChaCha8Rng;

/// Deterministic FNV-1a 64-bit hash used for sequence digests, key hashing, and Zipfian scrambling.
#[derive(Debug, Clone)]
pub struct Fnv1a64(u64);

impl Fnv1a64 {
    pub fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }

    #[inline]
    pub fn update_bytes(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 ^= u64::from(b);
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01B3);
        }
    }

    #[inline]
    pub fn update_u64(&mut self, v: u64) {
        self.update_bytes(&v.to_le_bytes());
    }

    #[inline]
    pub fn finish(self) -> u64 {
        self.0
    }

    pub fn finish_hex(self) -> String {
        format!("{:016x}", self.0)
    }
}

impl Default for Fnv1a64 {
    fn default() -> Self {
        Self::new()
    }
}

#[inline]
pub fn fnv1a_bytes(bytes: &[u8]) -> u64 {
    let mut h = Fnv1a64::new();
    h.update_bytes(bytes);
    h.finish()
}

#[inline]
fn fnv_hash_u64(mut val: u64) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for _ in 0..8 {
        let octet = val & 0xff;
        val >>= 8;
        hash ^= octet;
        hash = hash.wrapping_mul(0x0000_0100_0000_01B3);
    }
    hash
}

/// Standard YCSB Gray et al. (1994) Zipfian generator over `[0, items)`.
#[derive(Debug, Clone)]
pub struct ZipfianGenerator {
    items: u64,
    theta: f64,
    alpha: f64,
    zetan: f64,
    eta: f64,
    half_pow_theta: f64,
}

impl ZipfianGenerator {
    pub fn new(items: u64, theta: f64) -> Self {
        let items = items.max(1);
        let zeta2 = Self::zeta_static(2, theta);
        let zetan = Self::zeta_static(items, theta);
        let alpha = 1.0 / (1.0 - theta);
        let eta = if items > 1 {
            (1.0 - (2.0 / items as f64).powf(1.0 - theta)) / (1.0 - zeta2 / zetan)
        } else {
            0.0
        };
        let half_pow_theta = 1.0 + 0.5f64.powf(theta);
        Self {
            items,
            theta,
            alpha,
            zetan,
            eta,
            half_pow_theta,
        }
    }

    /// Compute harmonic zeta sum `sum_{i=1..=n} (1 / i^theta)`.
    /// Exact summation up to 100k, Euler-Maclaurin approximation above for instant startup at 1M+.
    fn zeta_static(n: u64, theta: f64) -> f64 {
        if n <= 100_000 {
            let mut sum = 0.0;
            for i in 1..=n {
                sum += 1.0 / (i as f64).powf(theta);
            }
            return sum;
        }
        let mut sum = 0.0;
        let cutoff = 10_000u64;
        for i in 1..=cutoff {
            sum += 1.0 / (i as f64).powf(theta);
        }
        // Euler-Maclaurin integral tail from cutoff+0.5 to n+0.5
        let one_minus_theta = 1.0 - theta;
        let a = cutoff as f64 + 0.5;
        let b = n as f64 + 0.5;
        sum + (b.powf(one_minus_theta) - a.powf(one_minus_theta)) / one_minus_theta
    }

    #[inline]
    pub fn next_rank(&self, rng: &mut ChaCha8Rng) -> u64 {
        if self.items <= 1 {
            return 0;
        }
        let u: f64 = rng.random();
        let uz = u * self.zetan;
        if uz < 1.0 {
            return 0;
        }
        if uz < self.half_pow_theta {
            return 1;
        }
        let spread = self.items as f64 * (self.eta * u - self.eta + 1.0).powf(self.alpha);
        (spread as u64).min(self.items - 1)
    }

    /// YCSB ScrambledZipfian: scatters popular ranks across the keyspace via FNV-64 hash.
    #[inline]
    pub fn next_scrambled(&self, rng: &mut ChaCha8Rng) -> usize {
        let rank = self.next_rank(rng);
        (fnv_hash_u64(rank) % self.items) as usize
    }

    /// YCSB Latest distribution: most recently inserted keys (`current_count - 1`) are hottest.
    #[inline]
    pub fn next_latest(&self, current_count: usize, rng: &mut ChaCha8Rng) -> usize {
        let count = current_count.max(1) as u64;
        let rank = self.next_rank(rng) % count;
        (count - 1 - rank) as usize
    }

    pub fn theta(&self) -> f64 {
        self.theta
    }
}

#[inline]
fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Deterministic variable value size in `[min_size, max_size]` for a given key hash.
/// Uses a realistic skewed mix (mostly small-medium payloads, fewer larger payloads).
#[inline]
pub fn deterministic_value_size(key_hash: u64, min_size: usize, max_size: usize) -> usize {
    if min_size >= max_size {
        return min_size;
    }
    let mut s = key_hash ^ 0xA5A5_5A5A_1234_5678;
    let r = (splitmix64(&mut s) as f64) / (u64::MAX as f64);
    // Quadratic skew towards smaller values (more realistic than uniform)
    let skewed = r * r;
    let span = (max_size - min_size) as f64;
    min_size + (skewed * span) as usize
}

/// Fill `buf` (any length >= 1) with deterministic verifiable bytes derived from `(key_hash, seed, version)`.
/// When `buf.len() >= 16`, embeds `version` in bytes `0..8` so range scans can verify versioned items in O(1).
#[inline]
pub fn fill_verifiable_value(key_hash: u64, seed: u64, version: u64, buf: &mut [u8]) {
    let mut state = seed
        ^ key_hash.wrapping_mul(0x9E37_79B9_7F4A_7C15)
        ^ version.wrapping_mul(0xBF58_476D_1CE4_E5B9)
        ^ (buf.len() as u64).wrapping_mul(0x94D0_49BB_1331_11EB);

    let payload = if buf.len() >= 16 {
        buf[0..8].copy_from_slice(&version.to_le_bytes());
        &mut buf[8..]
    } else {
        buf
    };

    let mut chunks = payload.chunks_exact_mut(8);
    for chunk in &mut chunks {
        chunk.copy_from_slice(&splitmix64(&mut state).to_le_bytes());
    }
    let rem = chunks.into_remainder();
    if !rem.is_empty() {
        let last = splitmix64(&mut state).to_le_bytes();
        rem.copy_from_slice(&last[..rem.len()]);
    }
}

/// Verify `actual` against the exact expected `(key_hash, seed, version)` using a reusable scratch buffer.
#[inline]
pub fn verify_verifiable_value(
    key_hash: u64,
    seed: u64,
    version: u64,
    actual: &[u8],
    scratch: &mut Vec<u8>,
) -> bool {
    scratch.resize(actual.len(), 0);
    fill_verifiable_value(key_hash, seed, version, scratch);
    actual == scratch.as_slice()
}

/// Self-describing verification for values of length >= 16: extracts embedded `version`
/// from `actual[0..8]` and validates the remaining deterministic checksum stream.
#[inline]
pub fn verify_self_describing_value(
    key_hash: u64,
    seed: u64,
    actual: &[u8],
    scratch: &mut Vec<u8>,
) -> Option<u64> {
    if actual.len() < 16 {
        return None;
    }
    let version = u64::from_le_bytes(actual[0..8].try_into().expect("8-byte header"));
    if verify_verifiable_value(key_hash, seed, version, actual, scratch) {
        Some(version)
    } else {
        None
    }
}

/// Explicit Fisher-Yates shuffle using a deterministic ChaCha8Rng.
pub fn fisher_yates_shuffle<T>(slice: &mut [T], rng: &mut ChaCha8Rng) {
    for i in (1..slice.len()).rev() {
        let j = rng.random_range(0..=i);
        slice.swap(i, j);
    }
}
