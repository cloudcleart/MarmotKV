use std::time::Instant;

use anyhow::{Result, bail};

use crate::config::BenchmarkConfig;
use crate::engine::KvEngine;
use crate::metrics::collector::MetricsCollector;
use crate::workload::VerificationOutcome;
use crate::workload::generator::{
    OperationSequence, WorkloadPlan, decode_key, encode_key, existing_key_raw,
    fill_deterministic_value, verify_deterministic_value,
};

pub fn run_overwrite(
    engine: &dyn KvEngine,
    config: &BenchmarkConfig,
    plan: &WorkloadPlan,
    collector: &mut MetricsCollector,
) -> Result<()> {
    let OperationSequence::Overwrite { ref targets, .. } = plan.sequence else {
        bail!("mismatched plan for overwrite");
    };

    let mut key_buf = vec![0u8; config.key_size];
    let mut val_buf = vec![0u8; config.value_size];
    let logical_bytes = (config.key_size + config.value_size) as u64;

    for (op_idx, &target_idx) in targets.iter().enumerate() {
        let raw_key = existing_key_raw(target_idx);
        let version = (op_idx as u64) + 1;
        encode_key(raw_key, &mut key_buf);
        fill_deterministic_value(raw_key, config.seed, version, &mut val_buf);

        let t0 = Instant::now();
        let res = engine.put(&key_buf, &val_buf);
        let dur_ns = t0.elapsed().as_nanos() as u64;

        match res {
            Ok(()) => collector.record_ok(dur_ns, logical_bytes),
            Err(_) => collector.record_error(dur_ns),
        }
    }

    Ok(())
}

/// Verify after overwrite (outside timed window):
/// 1. Zero write errors.
/// 2. Full scan confirms key count remains exactly `N` and every key holds its latest expected version.
pub fn verify_overwrite(
    engine: &dyn KvEngine,
    config: &BenchmarkConfig,
    plan: &WorkloadPlan,
    collector: &MetricsCollector,
) -> Result<VerificationOutcome> {
    if collector.failed_ops > 0 {
        return Ok(VerificationOutcome {
            passed: false,
            details: format!(
                "{} overwrite operation(s) returned errors",
                collector.failed_ops
            ),
        });
    }

    let OperationSequence::Overwrite {
        ref expected_versions,
        ..
    } = plan.sequence
    else {
        bail!("mismatched plan for overwrite verification");
    };

    let n = config.num_entries;
    let mut start_key = vec![0u8; config.key_size];
    encode_key(0, &mut start_key);
    let mut scratch = vec![0u8; config.value_size];

    let mut expected_idx = 0u64;
    let mut mismatch: Option<String> = None;

    let scanned = engine.scan(&start_key, (n + 1) as usize, &mut |k, v| {
        if mismatch.is_some() {
            return Ok(());
        }
        let expected_raw = existing_key_raw(expected_idx);
        let expected_ver = expected_versions
            .get(expected_idx as usize)
            .copied()
            .unwrap_or(u64::MAX);
        match decode_key(k) {
            Ok(actual_raw) if actual_raw == expected_raw => {
                if !verify_deterministic_value(
                    expected_raw,
                    config.seed,
                    expected_ver,
                    v,
                    &mut scratch,
                ) {
                    mismatch = Some(format!(
                        "stale or corrupted value at index {expected_idx} (expected version {expected_ver})"
                    ));
                }
            }
            Ok(actual_raw) => {
                mismatch = Some(format!(
                    "key mismatch at position {expected_idx}: expected {expected_raw}, got {actual_raw}"
                ));
            }
            Err(err) => {
                mismatch = Some(format!("key decode error at position {expected_idx}: {err}"));
            }
        }
        expected_idx += 1;
        Ok(())
    })?;

    if let Some(reason) = mismatch {
        return Ok(VerificationOutcome {
            passed: false,
            details: reason,
        });
    }
    if scanned as u64 != n {
        return Ok(VerificationOutcome {
            passed: false,
            details: format!("expected {n} valid keys after overwrite, found {scanned}"),
        });
    }

    Ok(VerificationOutcome {
        passed: true,
        details: format!("verified all {n} keys hold latest overwritten versions"),
    })
}
