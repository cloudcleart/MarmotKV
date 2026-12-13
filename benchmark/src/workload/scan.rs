use std::time::Instant;

use anyhow::{Result, bail};

use crate::config::BenchmarkConfig;
use crate::engine::KvEngine;
use crate::metrics::collector::MetricsCollector;
use crate::workload::VerificationOutcome;
use crate::workload::generator::{
    OperationSequence, WorkloadPlan, decode_key, encode_key, existing_key_raw,
    verify_deterministic_value,
};

#[derive(Debug, Default)]
pub struct ScanViolations {
    pub short_scans: u64,
    pub key_order_errors: u64,
    pub value_errors: u64,
}

impl ScanViolations {
    pub fn total(&self) -> u64 {
        self.short_scans + self.key_order_errors + self.value_errors
    }
}

pub fn run_scanrandom(
    engine: &dyn KvEngine,
    config: &BenchmarkConfig,
    plan: &WorkloadPlan,
    collector: &mut MetricsCollector,
) -> Result<ScanViolations> {
    let OperationSequence::ScanRandom {
        ref starts,
        scan_length,
    } = plan.sequence
    else {
        bail!("mismatched plan for scanrandom");
    };

    let mut start_key = vec![0u8; config.key_size];
    let mut scratch = vec![0u8; config.value_size];
    let mut violations = ScanViolations::default();

    for &start_idx in starts {
        encode_key(existing_key_raw(start_idx), &mut start_key);

        let mut step = 0u64;
        let mut scan_bytes = 0u64;
        let mut op_valid = true;

        let t0 = Instant::now();
        let res = engine.scan(&start_key, scan_length, &mut |k, v| {
            let expected_raw = existing_key_raw(start_idx + step);
            scan_bytes += (k.len() + v.len()) as u64;
            match decode_key(k) {
                Ok(actual_raw) if actual_raw == expected_raw => {
                    if !verify_deterministic_value(expected_raw, config.seed, 0, v, &mut scratch) {
                        violations.value_errors += 1;
                        op_valid = false;
                    }
                }
                _ => {
                    violations.key_order_errors += 1;
                    op_valid = false;
                }
            }
            step += 1;
            Ok(())
        });
        let dur_ns = t0.elapsed().as_nanos() as u64;

        match res {
            Ok(count) => {
                if count != scan_length {
                    violations.short_scans += 1;
                    op_valid = false;
                }
                if op_valid {
                    collector.record_scan_ok(dur_ns, scan_bytes, count as u64);
                } else {
                    collector.record_scan_error(dur_ns, scan_bytes, count as u64);
                }
            }
            Err(_) => {
                collector.record_error(dur_ns);
            }
        }
    }

    Ok(violations)
}

pub fn verify_scanrandom(
    config: &BenchmarkConfig,
    collector: &MetricsCollector,
    violations: ScanViolations,
) -> VerificationOutcome {
    let expected_entries = config.scan_operations * (config.scan_length as u64);
    if collector.failed_ops > 0
        || violations.total() > 0
        || collector.scanned_entries != expected_entries
    {
        return VerificationOutcome {
            passed: false,
            details: format!(
                "scanrandom failed: scanned_entries={}/{}, failed_ops={}, short_scans={}, key_order_errors={}, value_errors={}",
                collector.scanned_entries,
                expected_entries,
                collector.failed_ops,
                violations.short_scans,
                violations.key_order_errors,
                violations.value_errors
            ),
        };
    }
    VerificationOutcome {
        passed: true,
        details: format!(
            "verified {} scans x {} entries ({} total entries, order & values valid)",
            config.scan_operations, config.scan_length, collector.scanned_entries
        ),
    }
}
