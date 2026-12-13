use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use chrono::Utc;
use tempfile::TempDir;

use crate::config::{BenchmarkConfig, EngineKind, WorkloadKind};
use crate::engine::EffectiveEngineConfig;
use crate::engine::factory::EngineFactory;
use crate::env_info::EnvironmentInfo;
use crate::metrics::collector::{compute_entries_per_sec, compute_mb_per_sec, compute_ops_per_sec};
use crate::metrics::result::{
    MeasuredRun, RawBenchmarkRecord, SummaryBenchmarkRecord, VALIDATION_FAILED, VALIDATION_PASSED,
    summarize_runs,
};
use crate::reporter::{console, csv as csv_reporter, report};
use crate::workload::generator::WorkloadPlan;
use crate::workload::{execute_workload, preload_dataset, run_warmup};

pub struct RunArtifacts {
    pub run_id: String,
    pub run_dir: PathBuf,
    pub raw_records: Vec<RawBenchmarkRecord>,
    pub summary_records: Vec<SummaryBenchmarkRecord>,
    pub engine_configs: BTreeMap<String, EffectiveEngineConfig>,
    pub environment: EnvironmentInfo,
}

pub struct BenchmarkRunner {
    config: BenchmarkConfig,
    engines: Vec<EngineKind>,
    run_id: String,
}

impl BenchmarkRunner {
    pub fn new(
        config: BenchmarkConfig,
        engines: Vec<EngineKind>,
        run_id: Option<String>,
    ) -> Result<Self> {
        config.validate()?;
        if engines.is_empty() {
            anyhow::bail!("at least one storage engine must be selected");
        }
        let run_id = run_id.unwrap_or_else(|| {
            format!("{}_{}", Utc::now().format("%Y%m%d_%H%M%S"), config.profile)
        });
        Ok(Self {
            config,
            engines,
            run_id,
        })
    }

    pub fn run_all(&self) -> Result<RunArtifacts> {
        let env = EnvironmentInfo::collect(EngineFactory::version_map(&self.engines));
        let run_dir = self.config.output_dir.join(&self.run_id);
        std::fs::create_dir_all(&run_dir).with_context(|| {
            format!("failed to create output directory '{}'", run_dir.display())
        })?;
        std::fs::create_dir_all(run_dir.join("charts"))?;

        // Step 2: Pre-generate deterministic workload plans shared identically across all engines.
        let mut plans: BTreeMap<WorkloadKind, WorkloadPlan> = BTreeMap::new();
        for &workload in &self.config.benchmarks {
            let plan = WorkloadPlan::generate(workload, &self.config)?;
            println!(
                "[plan] workload={:<11} digest={} (N={}, M={}, scan_ops={}, L={}, seed={})",
                workload,
                plan.digest,
                self.config.num_entries,
                self.config.num_operations,
                self.config.scan_operations,
                self.config.scan_length,
                self.config.seed
            );
            plans.insert(workload, plan);
        }

        let mut measured_runs = Vec::new();
        let mut engine_configs: BTreeMap<String, EffectiveEngineConfig> = BTreeMap::new();

        // Rotate engine order across repetitions to reduce thermal, OS page-cache, and ordering bias.
        for rep_idx in 0..self.config.repetitions {
            let repetition = rep_idx + 1;
            let mut rotated = self.engines.clone();
            let shift = rep_idx % rotated.len();
            rotated.rotate_left(shift);

            println!(
                "\n--- Repetition {}/{} | Engine order: {:?} ---",
                repetition,
                self.config.repetitions,
                rotated.iter().map(|e| e.as_str()).collect::<Vec<_>>()
            );

            for &engine_kind in &rotated {
                for &workload in &self.config.benchmarks {
                    let plan = &plans[&workload];
                    let (measured, eff_cfg) =
                        self.run_single(engine_kind, plan, repetition, &env.git_commit)?;
                    if let Some(cfg) = eff_cfg {
                        engine_configs
                            .entry(engine_kind.as_str().to_string())
                            .or_insert(cfg);
                    }
                    println!(
                        "  [{:<8} | {:<11} | rep {:>2}] {:>10.1} ops/s | {:>7.2} MB/s | P50={:>7.2}us P95={:>7.2}us P99={:>8.2}us Max={:>9.1}us | {}",
                        measured.record.engine,
                        measured.record.workload,
                        repetition,
                        measured.record.ops_per_sec,
                        measured.record.mb_per_sec,
                        measured.record.p50_us,
                        measured.record.p95_us,
                        measured.record.p99_us,
                        measured.record.max_us,
                        measured.record.validation_status
                    );
                    if measured.record.validation_status != VALIDATION_PASSED {
                        eprintln!("    VALIDATION DETAIL: {}", measured.validation_details);
                    }
                    measured_runs.push(measured);
                }
            }
        }

        let raw_records: Vec<RawBenchmarkRecord> =
            measured_runs.iter().map(|m| m.record.clone()).collect();
        let summary_records = summarize_runs(&measured_runs)?;

        // Persist all run artifacts cleanly.
        self.write_artifacts(
            &run_dir,
            &env,
            &engine_configs,
            &raw_records,
            &summary_records,
        )?;

        console::print_raw_table(&raw_records);
        console::print_summary_table(&summary_records);
        println!("Results saved to: {}", run_dir.display());

        Ok(RunArtifacts {
            run_id: self.run_id.clone(),
            run_dir,
            raw_records,
            summary_records,
            engine_configs,
            environment: env,
        })
    }

    pub fn run_single(
        &self,
        engine_kind: EngineKind,
        plan: &WorkloadPlan,
        repetition: usize,
        git_commit: &str,
    ) -> Result<(MeasuredRun, Option<EffectiveEngineConfig>)> {
        // Step 3: Isolated temporary DB directory (RAII cleanup guaranteed even on error/panic).
        let temp_dir = create_isolated_temp_dir(
            self.config.data_dir.as_deref(),
            engine_kind,
            plan.kind,
            repetition,
        )?;
        let db_path = temp_dir.path().to_path_buf();

        let engine = EngineFactory::open(engine_kind, &db_path, &self.config)?;
        let engine_version = engine
            .diagnostics()
            .map(|d| d.engine_version())
            .unwrap_or_else(|| EngineFactory::engine_version(engine_kind));
        let effective_cfg = engine.diagnostics().map(|d| d.effective_config());

        let stabilize_timeout = Duration::from_secs(self.config.stabilize_timeout_secs);

        // Step 4 & 5: Preload + Stabilize background tasks (not timed).
        if plan.kind.requires_preload() {
            preload_dataset(engine.as_ref(), &self.config)?;
            if let Some(diag) = engine.diagnostics() {
                let stab = diag.stabilize(stabilize_timeout)?;
                if !stab.settled {
                    eprintln!(
                        "  [warn] pre-workload stabilization did not fully settle for {}/{} within {}s: {}",
                        engine_kind, plan.kind, self.config.stabilize_timeout_secs, stab.note
                    );
                }
            }
        }

        // Step 6: Optional warmup (not timed).
        if !plan.warmup_targets.is_empty() {
            run_warmup(engine.as_ref(), &self.config, &plan.warmup_targets)?;
        }

        // Steps 7-11: Reset metrics, measure foreground workload, verify correctness.
        let exec = execute_workload(engine.as_ref(), &self.config, plan)?;

        // Step 12: Capture post-measurement background backlog snapshot immediately.
        let backlog_after_run = engine
            .diagnostics()
            .map(|d| d.backlog_snapshot().note)
            .unwrap_or_else(|| "unavailable".to_string());

        // For write workloads, also measure how long background flush/compaction takes to drain
        // AFTER foreground measurement stopped (kept strictly separate from foreground elapsed_seconds).
        let post_drain_seconds = if plan.kind.is_write_workload() {
            if let Some(diag) = engine.diagnostics() {
                let drain_t0 = Instant::now();
                let _ = diag.stabilize(stabilize_timeout)?;
                drain_t0.elapsed().as_secs_f64()
            } else {
                0.0
            }
        } else {
            0.0
        };

        // Step 14: Close database cleanly before directory cleanup.
        engine.close()?;

        // Step 15: Explicitly drop isolated temp_dir (also runs automatically on early return).
        drop(temp_dir);

        let latency = exec.collector.latency_summary_us();
        let ops_per_sec = compute_ops_per_sec(exec.collector.total_ops, exec.elapsed_seconds);
        let mb_per_sec = compute_mb_per_sec(exec.collector.total_bytes, exec.elapsed_seconds);
        let entries_per_sec =
            compute_entries_per_sec(exec.collector.scanned_entries, exec.elapsed_seconds);

        let validation_status = if exec.verification.passed && exec.collector.failed_ops == 0 {
            VALIDATION_PASSED.to_string()
        } else {
            VALIDATION_FAILED.to_string()
        };

        let record = RawBenchmarkRecord {
            run_id: self.run_id.clone(),
            timestamp: Utc::now().to_rfc3339(),
            git_commit: git_commit.to_string(),
            engine: engine_kind.as_str().to_string(),
            engine_version,
            workload: plan.kind.as_str().to_string(),
            profile: self.config.profile.clone(),
            repetition,
            seed: self.config.seed,
            threads: self.config.threads,
            num_entries: self.config.num_entries,
            operations: exec.collector.total_ops,
            key_size: self.config.key_size,
            value_size: self.config.value_size,
            scan_length: if plan.kind == WorkloadKind::ScanRandom {
                self.config.scan_length
            } else {
                0
            },
            total_bytes: exec.collector.total_bytes,
            elapsed_seconds: exec.elapsed_seconds,
            ops_per_sec,
            mb_per_sec,
            avg_us: latency.avg_us,
            p50_us: latency.p50_us,
            p95_us: latency.p95_us,
            p99_us: latency.p99_us,
            max_us: latency.max_us,
            hits: exec.collector.hits,
            misses: exec.collector.misses,
            scanned_entries: exec.collector.scanned_entries,
            entries_per_sec,
            errors: exec.collector.failed_ops,
            validation_status,
            sequence_digest: plan.digest.clone(),
            post_drain_seconds,
            backlog_after_run,
        };

        let measured = MeasuredRun {
            record,
            histogram: exec.collector.histogram().clone(),
            validation_details: exec.verification.details,
        };

        Ok((measured, effective_cfg))
    }

    fn write_artifacts(
        &self,
        run_dir: &Path,
        env: &EnvironmentInfo,
        engine_configs: &BTreeMap<String, EffectiveEngineConfig>,
        raw_records: &[RawBenchmarkRecord],
        summary_records: &[SummaryBenchmarkRecord],
    ) -> Result<()> {
        std::fs::write(run_dir.join("config.toml"), self.config.to_toml_string()?)?;
        std::fs::write(
            run_dir.join("environment.json"),
            serde_json::to_string_pretty(env)?,
        )?;
        std::fs::write(
            run_dir.join("engine_configs.json"),
            serde_json::to_string_pretty(engine_configs)?,
        )?;
        csv_reporter::write_raw_csv(run_dir.join("raw.csv"), raw_records)?;
        csv_reporter::write_summary_csv(run_dir.join("summary.csv"), summary_records)?;
        report::write_markdown_report(
            run_dir.join("report.md"),
            &self.run_id,
            &self.config,
            env,
            engine_configs,
            summary_records,
        )?;
        Ok(())
    }
}

fn create_isolated_temp_dir(
    parent: Option<&Path>,
    engine: EngineKind,
    workload: WorkloadKind,
    repetition: usize,
) -> Result<TempDir> {
    let prefix = format!(
        "marmotkv-bench-{}-{}-r{}-",
        engine.as_str(),
        workload.as_str(),
        repetition
    );
    let mut builder = tempfile::Builder::new();
    builder.prefix(&prefix);
    let dir = if let Some(parent) = parent {
        std::fs::create_dir_all(parent)?;
        builder.tempdir_in(parent)?
    } else {
        builder.tempdir()?
    };
    Ok(dir)
}
