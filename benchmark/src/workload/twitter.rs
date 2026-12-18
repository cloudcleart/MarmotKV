use std::collections::HashMap;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::time::Instant;

use anyhow::{Context, Result, ensure};

use crate::config::{BenchmarkConfig, WorkloadKind};
use crate::engine::KvEngine;
use crate::metrics::collector::MetricsCollector;
use crate::workload::VerificationOutcome;
use crate::workload::zipf::{Fnv1a64, fill_verifiable_value, fnv1a_bytes, verify_verifiable_value};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TraceOpKind {
    Get,
    Put,
    Delete,
}

#[derive(Debug, Clone, Copy)]
pub struct TraceOp {
    pub key_id: u32,
    pub kind: TraceOpKind,
    pub value_size: u16,
}

#[derive(Debug, Clone)]
pub struct TwitterTracePlan {
    pub kind: WorkloadKind,
    pub unique_keys: Vec<Vec<u8>>,
    pub key_hashes: Vec<u64>,
    pub warmup_ops: Vec<TraceOp>,
    pub measured_ops: Vec<TraceOp>,
    pub avg_key_size: usize,
    pub avg_value_size: usize,
    pub digest: String,
}

impl TwitterTracePlan {
    /// Load up to `max_ops` rows from an official Twitter Cache Trace CSV:
    /// `timestamp,anonymized_key,key_size,value_size,client_id,operation,ttl`
    /// Interns keys once outside the timed window so all engines replay the exact same stream.
    pub fn load(kind: WorkloadKind, path: &Path, config: &BenchmarkConfig) -> Result<Self> {
        let file = File::open(path).with_context(|| {
            format!(
                "failed to open Twitter trace '{}'; run benchmark/scripts/download_datasets.sh first",
                path.display()
            )
        })?;
        let reader = BufReader::with_capacity(512 * 1024, file);

        let max_total = config.num_operations;
        let mut intern: HashMap<String, u32> = HashMap::with_capacity(max_total / 4);
        let mut unique_keys: Vec<Vec<u8>> = Vec::new();
        let mut key_hashes: Vec<u64> = Vec::new();
        let mut all_ops: Vec<TraceOp> = Vec::with_capacity(max_total);
        let mut total_key_bytes = 0usize;
        let mut total_val_bytes = 0usize;
        let mut write_count = 0usize;

        let mut hasher = Fnv1a64::new();
        hasher.update_bytes(kind.as_str().as_bytes());
        hasher.update_u64(config.seed);

        for (line_no, line_res) in reader.lines().enumerate() {
            if all_ops.len() >= max_total {
                break;
            }
            let line = line_res.with_context(|| {
                format!(
                    "failed reading line {} of '{}'",
                    line_no + 1,
                    path.display()
                )
            })?;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let mut cols = trimmed.split(',');
            let _ts = cols.next();
            let Some(key_str) = cols.next() else {
                continue;
            };
            let _key_size = cols.next();
            let Some(val_size_str) = cols.next() else {
                continue;
            };
            let _client_id = cols.next();
            let Some(op_str) = cols.next() else {
                continue;
            };

            if key_str.is_empty() {
                continue;
            }

            let op_kind = match op_str.trim() {
                "get" | "gets" => TraceOpKind::Get,
                "set" | "add" | "replace" | "cas" | "append" | "prepend" | "incr" | "decr" => {
                    TraceOpKind::Put
                }
                "delete" => TraceOpKind::Delete,
                _ => continue,
            };

            let raw_val_size: usize = val_size_str.trim().parse().unwrap_or(0);
            // MarmotKV treats empty values as tombstones and encodes WAL value_len as u16 (<= 65535).
            let value_size = match op_kind {
                TraceOpKind::Put => raw_val_size.clamp(1, 65_535) as u16,
                TraceOpKind::Get | TraceOpKind::Delete => 0,
            };

            let key_id = if let Some(&id) = intern.get(key_str) {
                id
            } else {
                let id = unique_keys.len() as u32;
                let key_bytes = key_str.as_bytes().to_vec();
                let kh = fnv1a_bytes(&key_bytes);
                intern.insert(key_str.to_string(), id);
                unique_keys.push(key_bytes);
                key_hashes.push(kh);
                id
            };

            total_key_bytes += unique_keys[key_id as usize].len();
            if op_kind == TraceOpKind::Put {
                total_val_bytes += usize::from(value_size);
                write_count += 1;
            }

            hasher.update_u64(u64::from(key_id));
            hasher.update_u64(op_kind as u64);
            hasher.update_u64(u64::from(value_size));

            all_ops.push(TraceOp {
                key_id,
                kind: op_kind,
                value_size,
            });
        }

        ensure!(
            !all_ops.is_empty(),
            "Twitter trace '{}' yielded 0 valid operations",
            path.display()
        );

        let split_at = ((all_ops.len() as f64) * config.trace_warmup_fraction) as usize;
        let measured_ops = all_ops.split_off(split_at);
        let warmup_ops = all_ops;
        ensure!(
            !measured_ops.is_empty(),
            "trace_warmup_fraction left 0 measured operations"
        );

        let total_ops = warmup_ops.len() + measured_ops.len();
        let avg_key_size = total_key_bytes / total_ops.max(1);
        let avg_value_size = if write_count > 0 {
            total_val_bytes / write_count
        } else {
            0
        };

        Ok(Self {
            kind,
            unique_keys,
            key_hashes,
            warmup_ops,
            measured_ops,
            avg_key_size,
            avg_value_size,
            digest: hasher.finish_hex(),
        })
    }
}

/// Runtime oracle state shared between untimed warm-in and timed replay so every `get`
/// verifies exact hit/miss semantics and exact latest written value bytes.
pub struct TwitterOracle {
    /// `latest[key_id] = Some((version, value_len))` if live, `None` if absent/deleted.
    latest: Vec<Option<(u64, u16)>>,
    next_version: u64,
}

impl TwitterOracle {
    pub fn new(num_unique_keys: usize) -> Self {
        Self {
            latest: vec![None; num_unique_keys],
            next_version: 1,
        }
    }
}

/// Replay the untimed warm-in prefix of the Twitter trace to populate a realistic live working set.
pub fn warmup_twitter_trace(
    engine: &dyn KvEngine,
    config: &BenchmarkConfig,
    plan: &TwitterTracePlan,
    oracle: &mut TwitterOracle,
) -> Result<()> {
    let mut val_buf = Vec::with_capacity(4096);
    for &op in &plan.warmup_ops {
        let idx = op.key_id as usize;
        let key = &plan.unique_keys[idx];
        match op.kind {
            TraceOpKind::Get => {
                let _ = engine.get(key)?;
            }
            TraceOpKind::Put => {
                let ver = oracle.next_version;
                oracle.next_version += 1;
                let vlen = usize::from(op.value_size);
                val_buf.resize(vlen, 0);
                fill_verifiable_value(plan.key_hashes[idx], config.seed, ver, &mut val_buf);
                engine.put(key, &val_buf)?;
                oracle.latest[idx] = Some((ver, op.value_size));
            }
            TraceOpKind::Delete => {
                engine.delete(key)?;
                oracle.latest[idx] = None;
            }
        }
    }
    Ok(())
}

/// Execute the timed Twitter production trace replay with exact hit/miss & value oracle validation.
pub fn run_twitter_trace(
    engine: &dyn KvEngine,
    config: &BenchmarkConfig,
    plan: &TwitterTracePlan,
    oracle: &mut TwitterOracle,
) -> Result<(MetricsCollector, f64, VerificationOutcome)> {
    let mut collector = MetricsCollector::new()?;
    let mut val_buf = Vec::with_capacity(4096);
    let mut scratch = Vec::with_capacity(4096);
    let mut oracle_mismatches = 0u64;
    let mut puts_ok = 0u64;
    let mut deletes_ok = 0u64;

    let start = Instant::now();
    for &op in &plan.measured_ops {
        let idx = op.key_id as usize;
        let key = &plan.unique_keys[idx];

        match op.kind {
            TraceOpKind::Get => {
                let expected = oracle.latest[idx];

                let t0 = Instant::now();
                let res = engine.get(key);
                let dur_ns = t0.elapsed().as_nanos() as u64;

                match (res, expected) {
                    (Ok(Some(val)), Some((exp_ver, exp_len))) => {
                        let bytes = (key.len() + val.len()) as u64;
                        if val.len() == usize::from(exp_len)
                            && verify_verifiable_value(
                                plan.key_hashes[idx],
                                config.seed,
                                exp_ver,
                                &val,
                                &mut scratch,
                            )
                        {
                            collector.record_hit(dur_ns, bytes);
                        } else {
                            oracle_mismatches += 1;
                            collector.record_error(dur_ns);
                        }
                    }
                    (Ok(None), None) => {
                        collector.record_miss(dur_ns, key.len() as u64);
                    }
                    (Ok(None), Some(_)) => {
                        oracle_mismatches += 1;
                        collector.record_miss_as_error(dur_ns, key.len() as u64);
                    }
                    (Ok(Some(val)), None) => {
                        oracle_mismatches += 1;
                        collector.record_unexpected_hit(dur_ns, (key.len() + val.len()) as u64);
                    }
                    (Err(_), _) => collector.record_error(dur_ns),
                }
            }
            TraceOpKind::Put => {
                let ver = oracle.next_version;
                oracle.next_version += 1;
                let vlen = usize::from(op.value_size);
                val_buf.resize(vlen, 0);
                fill_verifiable_value(plan.key_hashes[idx], config.seed, ver, &mut val_buf);

                let t0 = Instant::now();
                let res = engine.put(key, &val_buf);
                let dur_ns = t0.elapsed().as_nanos() as u64;

                match res {
                    Ok(()) => {
                        oracle.latest[idx] = Some((ver, op.value_size));
                        puts_ok += 1;
                        collector.record_ok(dur_ns, (key.len() + vlen) as u64);
                    }
                    Err(_) => collector.record_error(dur_ns),
                }
            }
            TraceOpKind::Delete => {
                let t0 = Instant::now();
                let res = engine.delete(key);
                let dur_ns = t0.elapsed().as_nanos() as u64;

                match res {
                    Ok(()) => {
                        oracle.latest[idx] = None;
                        deletes_ok += 1;
                        collector.record_ok(dur_ns, key.len() as u64);
                    }
                    Err(_) => collector.record_error(dur_ns),
                }
            }
        }
    }
    let elapsed = start.elapsed().as_secs_f64();

    let verification = if collector.failed_ops > 0 || oracle_mismatches > 0 {
        VerificationOutcome {
            passed: false,
            details: format!(
                "{} failed: failed_ops={}, oracle_mismatches={}",
                plan.kind, collector.failed_ops, oracle_mismatches
            ),
        }
    } else {
        let total_gets = collector.hits + collector.misses;
        let hit_pct = if total_gets > 0 {
            (collector.hits as f64 / total_gets as f64) * 100.0
        } else {
            0.0
        };
        VerificationOutcome {
            passed: true,
            details: format!(
                "{} passed: ops={}, gets={} (hit={:.1}%), puts={}, deletes={}",
                plan.kind, collector.total_ops, total_gets, hit_pct, puts_ok, deletes_ok
            ),
        }
    };

    Ok((collector, elapsed, verification))
}
