pub mod fill;
pub mod generator;
pub mod overwrite;
pub mod read;
pub mod scan;

use std::time::Instant;

use anyhow::Result;

use crate::config::BenchmarkConfig;
use crate::engine::KvEngine;
use crate::metrics::collector::MetricsCollector;
use crate::workload::generator::{
    WorkloadPlan, encode_key, existing_key_raw, fill_deterministic_value,
};

#[derive(Debug, Clone)]
pub struct VerificationOutcome {
    pub passed: bool,
    pub details: String,
}

#[derive(Debug)]
pub struct ExecutionStats {
    pub collector: MetricsCollector,
    pub elapsed_seconds: f64,
    pub verification: VerificationOutcome,
}

/// Preload `N` sequential keys (`2*0, 2*1, ..., 2*(N-1)`) with version `0`.
/// Not included in measured workload time.
pub fn preload_dataset(engine: &dyn KvEngine, config: &BenchmarkConfig) -> Result<()> {
    let mut key_buf = vec![0u8; config.key_size];
    let mut val_buf = vec![0u8; config.value_size];
    for idx in 0..config.num_entries {
        let raw_key = existing_key_raw(idx);
        encode_key(raw_key, &mut key_buf);
        fill_deterministic_value(raw_key, config.seed, 0, &mut val_buf);
        engine.put(&key_buf, &val_buf)?;
    }
    Ok(())
}

/// Optional read-only warmup phase (not timed) for preloaded workloads.
pub fn run_warmup(engine: &dyn KvEngine, config: &BenchmarkConfig, targets: &[u64]) -> Result<()> {
    if targets.is_empty() {
        return Ok(());
    }
    let mut key_buf = vec![0u8; config.key_size];
    for &idx in targets {
        encode_key(existing_key_raw(idx), &mut key_buf);
        let _ = engine.get(&key_buf)?;
    }
    Ok(())
}

/// Execute the timed measurement phase and post-run correctness verification for any workload.
pub fn execute_workload(
    engine: &dyn KvEngine,
    config: &BenchmarkConfig,
    plan: &WorkloadPlan,
) -> Result<ExecutionStats> {
    let mut collector = MetricsCollector::new()?;
    let start = Instant::now();

    match plan.kind {
        crate::config::WorkloadKind::FillSeq => {
            fill::run_fillseq(engine, config, plan, &mut collector)?;
            let elapsed_seconds = start.elapsed().as_secs_f64();
            let verification = fill::verify_fill(engine, config, &collector)?;
            Ok(ExecutionStats {
                collector,
                elapsed_seconds,
                verification,
            })
        }
        crate::config::WorkloadKind::FillRandom => {
            fill::run_fillrandom(engine, config, plan, &mut collector)?;
            let elapsed_seconds = start.elapsed().as_secs_f64();
            let verification = fill::verify_fill(engine, config, &collector)?;
            Ok(ExecutionStats {
                collector,
                elapsed_seconds,
                verification,
            })
        }
        crate::config::WorkloadKind::Overwrite => {
            overwrite::run_overwrite(engine, config, plan, &mut collector)?;
            let elapsed_seconds = start.elapsed().as_secs_f64();
            let verification = overwrite::verify_overwrite(engine, config, plan, &collector)?;
            Ok(ExecutionStats {
                collector,
                elapsed_seconds,
                verification,
            })
        }
        crate::config::WorkloadKind::ReadRandom => {
            let mismatches = read::run_readrandom(engine, config, plan, &mut collector)?;
            let elapsed_seconds = start.elapsed().as_secs_f64();
            let verification = read::verify_readrandom(&collector, mismatches);
            Ok(ExecutionStats {
                collector,
                elapsed_seconds,
                verification,
            })
        }
        crate::config::WorkloadKind::ReadMissing => {
            read::run_readmissing(engine, config, plan, &mut collector)?;
            let elapsed_seconds = start.elapsed().as_secs_f64();
            let verification = read::verify_readmissing(&collector);
            Ok(ExecutionStats {
                collector,
                elapsed_seconds,
                verification,
            })
        }
        crate::config::WorkloadKind::ScanRandom => {
            let violations = scan::run_scanrandom(engine, config, plan, &mut collector)?;
            let elapsed_seconds = start.elapsed().as_secs_f64();
            let verification = scan::verify_scanrandom(config, &collector, violations);
            Ok(ExecutionStats {
                collector,
                elapsed_seconds,
                verification,
            })
        }
    }
}
