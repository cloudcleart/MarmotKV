use anyhow::{Result, ensure};
use rand::RngExt;
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;

use crate::config::{BenchmarkConfig, WorkloadKind};

const DOMAIN_FILLRANDOM: u64 = 0x1111_2222_3333_4444;
const DOMAIN_OVERWRITE: u64 = 0x2222_3333_4444_5555;
const DOMAIN_READRANDOM: u64 = 0x3333_4444_5555_6666;
const DOMAIN_READMISSING: u64 = 0x4444_5555_6666_7777;
const DOMAIN_SCANRANDOM: u64 = 0x5555_6666_7777_8888;
const DOMAIN_WARMUP: u64 = 0x6666_7777_8888_9999;

/// Map logical index `i in 0..N` to even existing raw key `2 * i`.
#[inline]
pub fn existing_key_raw(index: u64) -> u64 {
    index.checked_mul(2).expect("existing key overflow")
}

/// Map logical index `i in 0..(N - 1)` to odd missing raw key `2 * i + 1`,
/// strictly inside `[existing_key_raw(0), existing_key_raw(N - 1)]`.
#[inline]
pub fn missing_key_raw(index: u64) -> u64 {
    index
        .checked_mul(2)
        .and_then(|v| v.checked_add(1))
        .expect("missing key overflow")
}

/// Encode `raw_key` into a fixed-length Big Endian byte buffer (`buf.len() >= 8`),
/// left-padded with zeros so numeric order equals lexicographic byte order.
#[inline]
pub fn encode_key(raw_key: u64, buf: &mut [u8]) {
    debug_assert!(buf.len() >= 8, "key buffer must be at least 8 bytes");
    let prefix_len = buf.len() - 8;
    buf[..prefix_len].fill(0);
    buf[prefix_len..].copy_from_slice(&raw_key.to_be_bytes());
}

/// Decode a fixed-length Big Endian key back into its `u64` raw value.
#[inline]
pub fn decode_key(bytes: &[u8]) -> Result<u64> {
    ensure!(bytes.len() >= 8, "key too short to decode: {}", bytes.len());
    let prefix_len = bytes.len() - 8;
    let tail: [u8; 8] = bytes[prefix_len..].try_into().expect("slice length is 8");
    Ok(u64::from_be_bytes(tail))
}

#[inline]
fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Fill `buf` with deterministic, high-entropy (incompressible) pseudo-random bytes
/// derived strictly from `(raw_key, seed, version)`.
#[inline]
pub fn fill_deterministic_value(raw_key: u64, seed: u64, version: u64, buf: &mut [u8]) {
    let mut state = seed
        ^ raw_key.wrapping_mul(0x9E37_79B9_7F4A_7C15)
        ^ version.wrapping_mul(0xBF58_476D_1CE4_E5B9)
        ^ (buf.len() as u64).wrapping_mul(0x94D0_49BB_1331_11EB);
    let mut chunks = buf.chunks_exact_mut(8);
    for chunk in &mut chunks {
        chunk.copy_from_slice(&splitmix64(&mut state).to_le_bytes());
    }
    let rem = chunks.into_remainder();
    if !rem.is_empty() {
        let last = splitmix64(&mut state).to_le_bytes();
        rem.copy_from_slice(&last[..rem.len()]);
    }
}

/// Verify `actual` against the deterministic value for `(raw_key, seed, version)`
/// using a caller-owned scratch buffer to avoid heap allocations.
#[inline]
pub fn verify_deterministic_value(
    raw_key: u64,
    seed: u64,
    version: u64,
    actual: &[u8],
    scratch: &mut [u8],
) -> bool {
    if actual.len() != scratch.len() {
        return false;
    }
    fill_deterministic_value(raw_key, seed, version, scratch);
    actual == scratch
}

/// Deterministic FNV-1a 64-bit hasher for operation sequence digests.
struct Fnv1a64(u64);

impl Fnv1a64 {
    fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }

    fn update_bytes(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 ^= u64::from(b);
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01B3);
        }
    }

    fn update_u64(&mut self, v: u64) {
        self.update_bytes(&v.to_le_bytes());
    }

    fn finish_hex(self) -> String {
        format!("{:016x}", self.0)
    }
}

/// Explicit Fisher-Yates shuffle using a deterministic ChaCha8Rng.
pub fn fisher_yates_shuffle(slice: &mut [u64], rng: &mut ChaCha8Rng) {
    for i in (1..slice.len()).rev() {
        let j = rng.random_range(0..=i);
        slice.swap(i, j);
    }
}

#[derive(Debug, Clone)]
pub enum OperationSequence {
    FillSeq {
        num_entries: u64,
    },
    FillRandom {
        indices: Vec<u64>,
    },
    Overwrite {
        targets: Vec<u64>,
        expected_versions: Vec<u64>,
    },
    ReadRandom {
        targets: Vec<u64>,
    },
    ReadMissing {
        targets: Vec<u64>,
    },
    ScanRandom {
        starts: Vec<u64>,
        scan_length: usize,
    },
}

#[derive(Debug, Clone)]
pub struct WorkloadPlan {
    pub kind: WorkloadKind,
    pub sequence: OperationSequence,
    pub warmup_targets: Vec<u64>,
    pub digest: String,
}

impl WorkloadPlan {
    pub fn generate(kind: WorkloadKind, config: &BenchmarkConfig) -> Result<Self> {
        config.validate()?;
        let n = config.num_entries;
        let m = config.num_operations;
        let seed = config.seed;

        let mut hasher = Fnv1a64::new();
        hasher.update_bytes(kind.as_str().as_bytes());
        hasher.update_u64(n);
        hasher.update_u64(m);
        hasher.update_u64(config.scan_operations);
        hasher.update_u64(config.scan_length as u64);
        hasher.update_u64(config.key_size as u64);
        hasher.update_u64(config.value_size as u64);
        hasher.update_u64(seed);

        let sequence = match kind {
            WorkloadKind::FillSeq => {
                hasher.update_u64(n);
                OperationSequence::FillSeq { num_entries: n }
            }
            WorkloadKind::FillRandom => {
                let mut indices: Vec<u64> = (0..n).collect();
                let mut rng = ChaCha8Rng::seed_from_u64(seed ^ DOMAIN_FILLRANDOM);
                fisher_yates_shuffle(&mut indices, &mut rng);
                for &idx in &indices {
                    hasher.update_u64(idx);
                }
                OperationSequence::FillRandom { indices }
            }
            WorkloadKind::Overwrite => {
                let mut rng = ChaCha8Rng::seed_from_u64(seed ^ DOMAIN_OVERWRITE);
                let mut targets = Vec::with_capacity(m as usize);
                let mut expected_versions = vec![0u64; n as usize];
                for op_idx in 0..m {
                    let idx = rng.random_range(0..n);
                    let version = op_idx + 1;
                    targets.push(idx);
                    expected_versions[idx as usize] = version;
                    hasher.update_u64(idx);
                }
                OperationSequence::Overwrite {
                    targets,
                    expected_versions,
                }
            }
            WorkloadKind::ReadRandom => {
                let mut rng = ChaCha8Rng::seed_from_u64(seed ^ DOMAIN_READRANDOM);
                let mut targets = Vec::with_capacity(m as usize);
                for _ in 0..m {
                    let idx = rng.random_range(0..n);
                    targets.push(idx);
                    hasher.update_u64(idx);
                }
                OperationSequence::ReadRandom { targets }
            }
            WorkloadKind::ReadMissing => {
                ensure!(
                    n >= 2,
                    "readmissing requires num_entries >= 2 so odd keys stay within [0, 2*(N-1)]"
                );
                let mut rng = ChaCha8Rng::seed_from_u64(seed ^ DOMAIN_READMISSING);
                let mut targets = Vec::with_capacity(m as usize);
                let missing_domain = n - 1;
                for _ in 0..m {
                    let idx = rng.random_range(0..missing_domain);
                    targets.push(idx);
                    hasher.update_u64(idx);
                }
                OperationSequence::ReadMissing { targets }
            }
            WorkloadKind::ScanRandom => {
                let l = config.scan_length as u64;
                ensure!(
                    l <= n,
                    "scan_length ({l}) must be <= num_entries ({n}) so every scan returns {l} full entries"
                );
                let mut rng = ChaCha8Rng::seed_from_u64(seed ^ DOMAIN_SCANRANDOM);
                let max_start_inclusive = n - l;
                let mut starts = Vec::with_capacity(config.scan_operations as usize);
                for _ in 0..config.scan_operations {
                    let start_idx = rng.random_range(0..=max_start_inclusive);
                    starts.push(start_idx);
                    hasher.update_u64(start_idx);
                }
                OperationSequence::ScanRandom {
                    starts,
                    scan_length: config.scan_length,
                }
            }
        };

        let mut warmup_targets = Vec::new();
        if config.warmup_operations > 0 && kind.requires_preload() {
            let mut rng = ChaCha8Rng::seed_from_u64(seed ^ DOMAIN_WARMUP);
            warmup_targets.reserve(config.warmup_operations as usize);
            for _ in 0..config.warmup_operations {
                warmup_targets.push(rng.random_range(0..n));
            }
        }

        Ok(Self {
            kind,
            sequence,
            warmup_targets,
            digest: hasher.finish_hex(),
        })
    }
}
