use std::time::Instant;

use anyhow::{Result, bail};
use rand::{RngExt, SeedableRng};
use rand_chacha::ChaCha8Rng;

use crate::config::{BenchmarkConfig, WorkloadKind};
use crate::engine::KvEngine;
use crate::metrics::collector::MetricsCollector;
use crate::workload::VerificationOutcome;
use crate::workload::tranco::{load_tranco_keys, make_inserted_domain_key};
use crate::workload::zipf::{
    Fnv1a64, ZipfianGenerator, deterministic_value_size, fill_verifiable_value,
    fisher_yates_shuffle, fnv1a_bytes, verify_self_describing_value, verify_verifiable_value,
};

const DOMAIN_LOAD: u64 = 0x1010_2020_3030_4040;
const DOMAIN_YCSB_A: u64 = 0xA000_0000_0000_0001;
const DOMAIN_YCSB_B: u64 = 0xB000_0000_0000_0002;
const DOMAIN_YCSB_C: u64 = 0xC000_0000_0000_0003;
const DOMAIN_YCSB_D: u64 = 0xD000_0000_0000_0004;
const DOMAIN_YCSB_E: u64 = 0xE000_0000_0000_0005;
const DOMAIN_YCSB_F: u64 = 0xF000_0000_0000_0006;

#[derive(Debug, Clone, Copy)]
pub enum YcsbOp {
    Read { key_idx: usize },
    Update { key_idx: usize },
    Insert { key_idx: usize },
    Scan { start_key_idx: usize, limit: usize },
    ReadModifyWrite { key_idx: usize },
}

#[derive(Debug, Clone)]
pub struct YcsbPlan {
    pub kind: WorkloadKind,
    /// Preloaded Tranco reversed-domain keys (`0..num_entries`) plus any newly inserted keys (`num_entries..`).
    pub keys: Vec<Vec<u8>>,
    pub key_hashes: Vec<u64>,
    pub value_sizes: Vec<usize>,
    pub num_preloaded: usize,
    /// Deterministic insertion order for `ycsb-load` / preloading.
    pub load_order: Vec<usize>,
    /// Measured operations for YCSB A-F (empty for `ycsb-load`, which measures `load_order`).
    pub ops: Vec<YcsbOp>,
    pub avg_key_size: usize,
    pub avg_value_size: usize,
    pub digest: String,
}

impl YcsbPlan {
    pub fn generate(kind: WorkloadKind, config: &BenchmarkConfig) -> Result<Self> {
        let mut keys = load_tranco_keys(&config.tranco_path, config.num_entries)?;
        let num_preloaded = keys.len();

        let mut rng_load = ChaCha8Rng::seed_from_u64(config.seed ^ DOMAIN_LOAD);
        let mut load_order: Vec<usize> = (0..num_preloaded).collect();
        fisher_yates_shuffle(&mut load_order, &mut rng_load);

        let mut key_hashes: Vec<u64> = keys.iter().map(|k| fnv1a_bytes(k)).collect();
        let mut value_sizes: Vec<usize> = key_hashes
            .iter()
            .map(|&h| deterministic_value_size(h, config.min_value_size, config.max_value_size))
            .collect();

        let mut hasher = Fnv1a64::new();
        hasher.update_bytes(kind.as_str().as_bytes());
        hasher.update_u64(num_preloaded as u64);
        hasher.update_u64(config.seed);
        hasher.update_u64(config.zipf_theta.to_bits());

        let mut ops = Vec::new();
        match kind {
            WorkloadKind::YcsbLoad => {
                for &idx in &load_order {
                    hasher.update_u64(idx as u64);
                }
            }
            WorkloadKind::YcsbA
            | WorkloadKind::YcsbB
            | WorkloadKind::YcsbC
            | WorkloadKind::YcsbF => {
                let salt = match kind {
                    WorkloadKind::YcsbA => DOMAIN_YCSB_A,
                    WorkloadKind::YcsbB => DOMAIN_YCSB_B,
                    WorkloadKind::YcsbC => DOMAIN_YCSB_C,
                    WorkloadKind::YcsbF => DOMAIN_YCSB_F,
                    _ => unreachable!(),
                };
                let mut rng = ChaCha8Rng::seed_from_u64(config.seed ^ salt);
                let zipf = ZipfianGenerator::new(num_preloaded as u64, config.zipf_theta);
                ops.reserve(config.num_operations);

                for _ in 0..config.num_operations {
                    let key_idx = zipf.next_scrambled(&mut rng);
                    let roll: u8 = rng.random_range(0..100);
                    let op = match kind {
                        WorkloadKind::YcsbA => {
                            if roll < 50 {
                                YcsbOp::Read { key_idx }
                            } else {
                                YcsbOp::Update { key_idx }
                            }
                        }
                        WorkloadKind::YcsbB => {
                            if roll < 95 {
                                YcsbOp::Read { key_idx }
                            } else {
                                YcsbOp::Update { key_idx }
                            }
                        }
                        WorkloadKind::YcsbC => YcsbOp::Read { key_idx },
                        WorkloadKind::YcsbF => {
                            if roll < 50 {
                                YcsbOp::Read { key_idx }
                            } else {
                                YcsbOp::ReadModifyWrite { key_idx }
                            }
                        }
                        _ => unreachable!(),
                    };
                    hasher.update_u64(key_idx as u64);
                    hasher.update_u64(u64::from(roll));
                    ops.push(op);
                }
            }
            WorkloadKind::YcsbD => {
                let mut rng = ChaCha8Rng::seed_from_u64(config.seed ^ DOMAIN_YCSB_D);
                let zipf = ZipfianGenerator::new(
                    (num_preloaded + config.num_operations / 10) as u64,
                    config.zipf_theta,
                );
                ops.reserve(config.num_operations);
                let mut insert_seq = 0u64;

                for _ in 0..config.num_operations {
                    let roll: u8 = rng.random_range(0..100);
                    if roll < 95 {
                        let key_idx = zipf.next_latest(keys.len(), &mut rng);
                        hasher.update_u64(key_idx as u64);
                        ops.push(YcsbOp::Read { key_idx });
                    } else {
                        let base_idx = (insert_seq as usize) % num_preloaded;
                        let new_key = make_inserted_domain_key(&keys[base_idx], insert_seq);
                        let new_hash = fnv1a_bytes(&new_key);
                        let new_val_size = deterministic_value_size(
                            new_hash,
                            config.min_value_size,
                            config.max_value_size,
                        );
                        let key_idx = keys.len();
                        keys.push(new_key);
                        key_hashes.push(new_hash);
                        value_sizes.push(new_val_size);
                        insert_seq += 1;
                        hasher.update_u64(key_idx as u64);
                        ops.push(YcsbOp::Insert { key_idx });
                    }
                }
            }
            WorkloadKind::YcsbE => {
                let mut rng = ChaCha8Rng::seed_from_u64(config.seed ^ DOMAIN_YCSB_E);
                let zipf = ZipfianGenerator::new(num_preloaded as u64, config.zipf_theta);
                ops.reserve(config.scan_operations);
                let mut insert_seq = 0u64;

                for _ in 0..config.scan_operations {
                    let roll: u8 = rng.random_range(0..100);
                    if roll < 95 {
                        let start_key_idx = zipf.next_scrambled(&mut rng);
                        let limit = rng.random_range(1..=config.max_scan_length);
                        hasher.update_u64(start_key_idx as u64);
                        hasher.update_u64(limit as u64);
                        ops.push(YcsbOp::Scan {
                            start_key_idx,
                            limit,
                        });
                    } else {
                        let base_idx = (insert_seq as usize) % num_preloaded;
                        let new_key = make_inserted_domain_key(&keys[base_idx], insert_seq);
                        let new_hash = fnv1a_bytes(&new_key);
                        let new_val_size = deterministic_value_size(
                            new_hash,
                            config.min_value_size,
                            config.max_value_size,
                        );
                        let key_idx = keys.len();
                        keys.push(new_key);
                        key_hashes.push(new_hash);
                        value_sizes.push(new_val_size);
                        insert_seq += 1;
                        hasher.update_u64(key_idx as u64);
                        ops.push(YcsbOp::Insert { key_idx });
                    }
                }
            }
            _ => bail!("YcsbPlan::generate called with non-YCSB workload {kind}"),
        }

        let avg_key_size = keys.iter().map(Vec::len).sum::<usize>() / keys.len().max(1);
        let avg_value_size = value_sizes.iter().sum::<usize>() / value_sizes.len().max(1);

        Ok(Self {
            kind,
            keys,
            key_hashes,
            value_sizes,
            num_preloaded,
            load_order,
            ops,
            avg_key_size,
            avg_value_size,
            digest: hasher.finish_hex(),
        })
    }
}

/// Preload `num_preloaded` Tranco reversed-domain keys with version 0 (not timed).
pub fn preload_tranco(
    engine: &dyn KvEngine,
    config: &BenchmarkConfig,
    plan: &YcsbPlan,
) -> Result<()> {
    let mut val_buf = Vec::with_capacity(config.max_value_size);
    for &idx in &plan.load_order {
        let key = &plan.keys[idx];
        let vlen = plan.value_sizes[idx];
        val_buf.resize(vlen, 0);
        fill_verifiable_value(plan.key_hashes[idx], config.seed, 0, &mut val_buf);
        engine.put(key, &val_buf)?;
    }
    Ok(())
}

pub fn run_ycsb(
    engine: &dyn KvEngine,
    config: &BenchmarkConfig,
    plan: &YcsbPlan,
) -> Result<(MetricsCollector, f64, VerificationOutcome)> {
    let mut collector = MetricsCollector::new()?;
    let mut val_buf = Vec::with_capacity(config.max_value_size);
    let mut scratch = Vec::with_capacity(config.max_value_size);

    if plan.kind == WorkloadKind::YcsbLoad {
        let start = Instant::now();
        for &idx in &plan.load_order {
            let key = &plan.keys[idx];
            let vlen = plan.value_sizes[idx];
            val_buf.resize(vlen, 0);
            fill_verifiable_value(plan.key_hashes[idx], config.seed, 0, &mut val_buf);

            let t0 = Instant::now();
            let res = engine.put(key, &val_buf);
            let dur_ns = t0.elapsed().as_nanos() as u64;

            match res {
                Ok(()) => collector.record_ok(dur_ns, (key.len() + vlen) as u64),
                Err(_) => collector.record_error(dur_ns),
            }
        }
        let elapsed = start.elapsed().as_secs_f64();

        // Post-load verification (outside measurement window): verify sample + full count via scan.
        let verification = verify_ycsb_load(engine, config, plan, &collector)?;
        return Ok((collector, elapsed, verification));
    }

    // Track exact latest version for every key so every read & RMW catches stale or corrupted values.
    let mut versions = vec![0u64; plan.keys.len()];
    let mut value_mismatches = 0u64;
    let mut scan_order_errors = 0u64;
    let mut prev_scan_key = Vec::with_capacity(128);

    let start = Instant::now();
    for &op in &plan.ops {
        match op {
            YcsbOp::Read { key_idx } => {
                let key = &plan.keys[key_idx];
                let expected_ver = versions[key_idx];
                let expected_len = plan.value_sizes[key_idx];

                let t0 = Instant::now();
                let res = engine.get(key);
                let dur_ns = t0.elapsed().as_nanos() as u64;

                match res {
                    Ok(Some(val)) => {
                        let bytes = (key.len() + val.len()) as u64;
                        if val.len() == expected_len
                            && verify_verifiable_value(
                                plan.key_hashes[key_idx],
                                config.seed,
                                expected_ver,
                                &val,
                                &mut scratch,
                            )
                        {
                            collector.record_hit(dur_ns, bytes);
                        } else {
                            value_mismatches += 1;
                            collector.record_error(dur_ns);
                        }
                    }
                    Ok(None) => collector.record_miss_as_error(dur_ns, key.len() as u64),
                    Err(_) => collector.record_error(dur_ns),
                }
            }
            YcsbOp::Update { key_idx } | YcsbOp::Insert { key_idx } => {
                let key = &plan.keys[key_idx];
                let new_ver = versions[key_idx] + 1;
                let vlen = plan.value_sizes[key_idx];
                val_buf.resize(vlen, 0);
                fill_verifiable_value(plan.key_hashes[key_idx], config.seed, new_ver, &mut val_buf);

                let t0 = Instant::now();
                let res = engine.put(key, &val_buf);
                let dur_ns = t0.elapsed().as_nanos() as u64;

                match res {
                    Ok(()) => {
                        versions[key_idx] = new_ver;
                        collector.record_ok(dur_ns, (key.len() + vlen) as u64);
                    }
                    Err(_) => collector.record_error(dur_ns),
                }
            }
            YcsbOp::ReadModifyWrite { key_idx } => {
                let key = &plan.keys[key_idx];
                let expected_ver = versions[key_idx];
                let expected_len = plan.value_sizes[key_idx];
                let new_ver = expected_ver + 1;
                val_buf.resize(expected_len, 0);
                fill_verifiable_value(plan.key_hashes[key_idx], config.seed, new_ver, &mut val_buf);

                let t0 = Instant::now();
                let read_res = engine.get(key);
                let write_res = match &read_res {
                    Ok(Some(_)) => engine.put(key, &val_buf),
                    Ok(None) => Ok(()),
                    Err(_) => Ok(()),
                };
                let dur_ns = t0.elapsed().as_nanos() as u64;

                match (read_res, write_res) {
                    (Ok(Some(val)), Ok(())) => {
                        let bytes = (key.len() + val.len() + key.len() + expected_len) as u64;
                        if val.len() == expected_len
                            && verify_verifiable_value(
                                plan.key_hashes[key_idx],
                                config.seed,
                                expected_ver,
                                &val,
                                &mut scratch,
                            )
                        {
                            versions[key_idx] = new_ver;
                            collector.record_hit(dur_ns, bytes);
                        } else {
                            value_mismatches += 1;
                            collector.record_error(dur_ns);
                        }
                    }
                    (Ok(None), _) => collector.record_miss_as_error(dur_ns, key.len() as u64),
                    _ => collector.record_error(dur_ns),
                }
            }
            YcsbOp::Scan {
                start_key_idx,
                limit,
            } => {
                let start_key = &plan.keys[start_key_idx];
                let mut scan_bytes = 0u64;
                let mut op_valid = true;
                prev_scan_key.clear();

                let t0 = Instant::now();
                let res = engine.scan(start_key, limit, &mut |k, v| {
                    scan_bytes += (k.len() + v.len()) as u64;
                    if !prev_scan_key.is_empty() && k <= prev_scan_key.as_slice() {
                        scan_order_errors += 1;
                        op_valid = false;
                    }
                    let kh = fnv1a_bytes(k);
                    if verify_self_describing_value(kh, config.seed, v, &mut scratch).is_none() {
                        value_mismatches += 1;
                        op_valid = false;
                    }
                    prev_scan_key.clear();
                    prev_scan_key.extend_from_slice(k);
                    Ok(())
                });
                let dur_ns = t0.elapsed().as_nanos() as u64;

                match res {
                    Ok(count) => {
                        if count == 0 {
                            op_valid = false;
                        }
                        if op_valid {
                            collector.record_scan_ok(dur_ns, scan_bytes, count as u64);
                        } else {
                            collector.record_scan_error(dur_ns, scan_bytes, count as u64);
                        }
                    }
                    Err(_) => collector.record_error(dur_ns),
                }
            }
        }
    }
    let elapsed = start.elapsed().as_secs_f64();

    let verification = if collector.failed_ops > 0
        || value_mismatches > 0
        || scan_order_errors > 0
        || collector.misses > 0
    {
        VerificationOutcome {
            passed: false,
            details: format!(
                "{} failed: failed_ops={}, misses={}, value_mismatches={}, scan_order_errors={}",
                plan.kind,
                collector.failed_ops,
                collector.misses,
                value_mismatches,
                scan_order_errors
            ),
        }
    } else {
        VerificationOutcome {
            passed: true,
            details: format!(
                "{} passed: ops={}, hits={}, scanned_entries={}",
                plan.kind, collector.total_ops, collector.hits, collector.scanned_entries
            ),
        }
    };

    Ok((collector, elapsed, verification))
}

fn verify_ycsb_load(
    engine: &dyn KvEngine,
    config: &BenchmarkConfig,
    plan: &YcsbPlan,
    collector: &MetricsCollector,
) -> Result<VerificationOutcome> {
    if collector.failed_ops > 0 {
        return Ok(VerificationOutcome {
            passed: false,
            details: format!("ycsb-load had {} failed put(s)", collector.failed_ops),
        });
    }
    let mut prev_key: Vec<u8> = Vec::new();
    let mut scratch = Vec::with_capacity(config.max_value_size);
    let mut mismatch: Option<String> = None;

    let count = engine.scan(b"", plan.num_preloaded + 1, &mut |k, v| {
        if mismatch.is_some() {
            return Ok(());
        }
        if !prev_key.is_empty() && k <= prev_key.as_slice() {
            mismatch = Some("non-ascending key order after ycsb-load".to_string());
            return Ok(());
        }
        let kh = fnv1a_bytes(k);
        if verify_self_describing_value(kh, config.seed, v, &mut scratch) != Some(0) {
            mismatch = Some("corrupted value detected after ycsb-load".to_string());
            return Ok(());
        }
        prev_key.clear();
        prev_key.extend_from_slice(k);
        Ok(())
    })?;

    if let Some(reason) = mismatch {
        return Ok(VerificationOutcome {
            passed: false,
            details: reason,
        });
    }
    if count != plan.num_preloaded {
        return Ok(VerificationOutcome {
            passed: false,
            details: format!(
                "expected {} distinct Tranco keys after ycsb-load, found {}",
                plan.num_preloaded, count
            ),
        });
    }
    Ok(VerificationOutcome {
        passed: true,
        details: format!(
            "verified all {} Tranco domain records in ascending order",
            count
        ),
    })
}
