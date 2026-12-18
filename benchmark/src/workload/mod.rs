pub mod tranco;
pub mod twitter;
pub mod ycsb;
pub mod zipf;

use anyhow::{Result, bail};

use crate::config::{BenchmarkConfig, WorkloadKind};
use crate::engine::KvEngine;
use crate::metrics::collector::MetricsCollector;
use crate::workload::twitter::{
    TwitterOracle, TwitterTracePlan, run_twitter_trace, warmup_twitter_trace,
};
use crate::workload::ycsb::{YcsbPlan, preload_tranco, run_ycsb};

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

#[derive(Debug, Clone)]
pub enum WorkloadPlan {
    Ycsb(YcsbPlan),
    Twitter(TwitterTracePlan),
}

impl WorkloadPlan {
    pub fn generate(kind: WorkloadKind, config: &BenchmarkConfig) -> Result<Self> {
        config.validate()?;
        if kind.is_ycsb() {
            Ok(Self::Ycsb(YcsbPlan::generate(kind, config)?))
        } else if let Some(path) = config.twitter_trace_path(kind) {
            Ok(Self::Twitter(TwitterTracePlan::load(kind, path, config)?))
        } else {
            bail!("unsupported workload kind: {kind}")
        }
    }

    pub fn kind(&self) -> WorkloadKind {
        match self {
            Self::Ycsb(p) => p.kind,
            Self::Twitter(p) => p.kind,
        }
    }

    pub fn digest(&self) -> &str {
        match self {
            Self::Ycsb(p) => &p.digest,
            Self::Twitter(p) => &p.digest,
        }
    }

    pub fn avg_key_size(&self) -> usize {
        match self {
            Self::Ycsb(p) => p.avg_key_size,
            Self::Twitter(p) => p.avg_key_size,
        }
    }

    pub fn avg_value_size(&self) -> usize {
        match self {
            Self::Ycsb(p) => p.avg_value_size,
            Self::Twitter(p) => p.avg_value_size,
        }
    }

    pub fn dataset_entries(&self) -> u64 {
        match self {
            Self::Ycsb(p) => p.num_preloaded as u64,
            Self::Twitter(p) => p.unique_keys.len() as u64,
        }
    }

    pub fn summary_banner(&self) -> String {
        match self {
            Self::Ycsb(p) => format!(
                "Tranco+YCSB N={}, ops={}, avg_key={}B, avg_val={}B",
                p.num_preloaded,
                if p.kind == WorkloadKind::YcsbLoad {
                    p.load_order.len()
                } else {
                    p.ops.len()
                },
                p.avg_key_size,
                p.avg_value_size
            ),
            Self::Twitter(p) => format!(
                "TwitterTrace unique_keys={}, warmup={}, measured={}, avg_key={}B, avg_val={}B",
                p.unique_keys.len(),
                p.warmup_ops.len(),
                p.measured_ops.len(),
                p.avg_key_size,
                p.avg_value_size
            ),
        }
    }
}

/// Prepared per-run state produced during untimed preload / warm-in.
pub enum PreparedState {
    None,
    Twitter(TwitterOracle),
}

/// Run untimed preload / warm-in prior to stabilization and measurement.
pub fn prepare_workload(
    engine: &dyn KvEngine,
    config: &BenchmarkConfig,
    plan: &WorkloadPlan,
) -> Result<PreparedState> {
    match plan {
        WorkloadPlan::Ycsb(ycsb_plan) => {
            if ycsb_plan.kind.requires_tranco_preload() {
                preload_tranco(engine, config, ycsb_plan)?;
            }
            Ok(PreparedState::None)
        }
        WorkloadPlan::Twitter(trace_plan) => {
            let mut oracle = TwitterOracle::new(trace_plan.unique_keys.len());
            warmup_twitter_trace(engine, config, trace_plan, &mut oracle)?;
            Ok(PreparedState::Twitter(oracle))
        }
    }
}

/// Execute the timed measurement phase and verification.
pub fn execute_workload(
    engine: &dyn KvEngine,
    config: &BenchmarkConfig,
    plan: &WorkloadPlan,
    prepared: &mut PreparedState,
) -> Result<ExecutionStats> {
    match (plan, prepared) {
        (WorkloadPlan::Ycsb(ycsb_plan), _) => {
            let (collector, elapsed_seconds, verification) = run_ycsb(engine, config, ycsb_plan)?;
            Ok(ExecutionStats {
                collector,
                elapsed_seconds,
                verification,
            })
        }
        (WorkloadPlan::Twitter(trace_plan), PreparedState::Twitter(oracle)) => {
            let (collector, elapsed_seconds, verification) =
                run_twitter_trace(engine, config, trace_plan, oracle)?;
            Ok(ExecutionStats {
                collector,
                elapsed_seconds,
                verification,
            })
        }
        _ => bail!("mismatched prepared state for workload {}", plan.kind()),
    }
}
