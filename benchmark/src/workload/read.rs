use std::time::Instant;

use anyhow::{Result, bail};

use crate::config::BenchmarkConfig;
use crate::engine::KvEngine;
use crate::metrics::collector::MetricsCollector;
use crate::workload::VerificationOutcome;
use crate::workload::generator::{
    OperationSequence, WorkloadPlan, encode_key, existing_key_raw, missing_key_raw,
    verify_deterministic_value,
};

pub fn run_readrandom(
    engine: &dyn KvEngine,
    config: &BenchmarkConfig,
    plan: &WorkloadPlan,
    collector: &mut MetricsCollector,
) -> Result<u64> {
    let OperationSequence::ReadRandom { ref targets } = plan.sequence else {
        bail!("mismatched plan for readrandom");
    };

    let mut key_buf = vec![0u8; config.key_size];
    let mut scratch = vec![0u8; config.value_size];
    let mut value_mismatches = 0u64;

    for &idx in targets {
        let raw_key = existing_key_raw(idx);
        encode_key(raw_key, &mut key_buf);

        let t0 = Instant::now();
        let res = engine.get(&key_buf);
        let dur_ns = t0.elapsed().as_nanos() as u64;

        match res {
            Ok(Some(val)) => {
                let bytes = (config.key_size + val.len()) as u64;
                if verify_deterministic_value(raw_key, config.seed, 0, &val, &mut scratch) {
                    collector.record_hit(dur_ns, bytes);
                } else {
                    value_mismatches += 1;
                    collector.record_error(dur_ns);
                }
            }
            Ok(None) => {
                // Unexpected miss on readrandom (expected 100% hit rate).
                collector.record_miss_as_error(dur_ns, config.key_size as u64);
            }
            Err(_) => {
                collector.record_error(dur_ns);
            }
        }
    }

    Ok(value_mismatches)
}

pub fn verify_readrandom(
    collector: &MetricsCollector,
    value_mismatches: u64,
) -> VerificationOutcome {
    if collector.failed_ops > 0 || collector.misses > 0 || value_mismatches > 0 {
        return VerificationOutcome {
            passed: false,
            details: format!(
                "readrandom failed: hits={}, misses={}, value_mismatches={}, failed_ops={}",
                collector.hits, collector.misses, value_mismatches, collector.failed_ops
            ),
        };
    }
    VerificationOutcome {
        passed: true,
        details: format!(
            "100% hit rate ({}/{}) with verified value integrity",
            collector.hits, collector.total_ops
        ),
    }
}

pub fn run_readmissing(
    engine: &dyn KvEngine,
    config: &BenchmarkConfig,
    plan: &WorkloadPlan,
    collector: &mut MetricsCollector,
) -> Result<()> {
    let OperationSequence::ReadMissing { ref targets } = plan.sequence else {
        bail!("mismatched plan for readmissing");
    };

    let mut key_buf = vec![0u8; config.key_size];
    let key_bytes = config.key_size as u64;

    for &idx in targets {
        let raw_key = missing_key_raw(idx);
        encode_key(raw_key, &mut key_buf);

        let t0 = Instant::now();
        let res = engine.get(&key_buf);
        let dur_ns = t0.elapsed().as_nanos() as u64;

        match res {
            Ok(None) => collector.record_miss(dur_ns, key_bytes),
            Ok(Some(val)) => {
                // Unexpected hit on a missing odd key.
                collector.record_unexpected_hit(dur_ns, (config.key_size + val.len()) as u64);
            }
            Err(_) => collector.record_error(dur_ns),
        }
    }

    Ok(())
}

pub fn verify_readmissing(collector: &MetricsCollector) -> VerificationOutcome {
    if collector.failed_ops > 0 || collector.hits > 0 {
        return VerificationOutcome {
            passed: false,
            details: format!(
                "readmissing failed: expected 0 hits, got hits={}, misses={}, failed_ops={}",
                collector.hits, collector.misses, collector.failed_ops
            ),
        };
    }
    VerificationOutcome {
        passed: true,
        details: format!(
            "0% hit rate ({} misses / {} ops)",
            collector.misses, collector.total_ops
        ),
    }
}
