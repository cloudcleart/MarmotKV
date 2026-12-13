use std::collections::BTreeMap;

use anyhow::Result;
use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};

use crate::metrics::collector::histogram_summary_us;

pub const VALIDATION_PASSED: &str = "PASSED";
pub const VALIDATION_FAILED: &str = "FAILED";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawBenchmarkRecord {
    pub run_id: String,
    pub timestamp: String,
    pub git_commit: String,
    pub engine: String,
    pub engine_version: String,
    pub workload: String,
    pub profile: String,
    pub repetition: usize,
    pub seed: u64,
    pub threads: usize,
    pub num_entries: u64,
    pub operations: u64,
    pub key_size: usize,
    pub value_size: usize,
    pub scan_length: usize,
    pub total_bytes: u64,
    pub elapsed_seconds: f64,
    pub ops_per_sec: f64,
    pub mb_per_sec: f64,
    pub avg_us: f64,
    pub p50_us: f64,
    pub p95_us: f64,
    pub p99_us: f64,
    pub max_us: f64,
    pub hits: u64,
    pub misses: u64,
    pub scanned_entries: u64,
    pub entries_per_sec: f64,
    pub errors: u64,
    pub validation_status: String,
    pub sequence_digest: String,
    pub post_drain_seconds: f64,
    pub backlog_after_run: String,
}

#[derive(Debug, Clone)]
pub struct SampleStats {
    pub median: f64,
    pub mean: f64,
    pub stddev: f64,
    pub min: f64,
    pub max: f64,
    pub cv: f64,
}

impl SampleStats {
    pub fn from_values(values: &[f64]) -> Self {
        if values.is_empty() {
            return Self {
                median: 0.0,
                mean: 0.0,
                stddev: 0.0,
                min: 0.0,
                max: 0.0,
                cv: 0.0,
            };
        }
        let mut sorted = values.to_vec();
        sorted.sort_by(|a, b| a.total_cmp(b));
        let n = sorted.len();
        let median = if n % 2 == 1 {
            sorted[n / 2]
        } else {
            (sorted[n / 2 - 1] + sorted[n / 2]) / 2.0
        };
        let min = sorted[0];
        let max = sorted[n - 1];
        let mean = sorted.iter().sum::<f64>() / (n as f64);
        let variance = if n > 1 {
            sorted
                .iter()
                .map(|v| {
                    let d = v - mean;
                    d * d
                })
                .sum::<f64>()
                / ((n - 1) as f64)
        } else {
            0.0
        };
        let stddev = variance.sqrt();
        let cv = if mean.abs() > f64::EPSILON {
            stddev / mean
        } else {
            0.0
        };

        Self {
            median,
            mean,
            stddev,
            min,
            max,
            cv,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummaryBenchmarkRecord {
    pub run_id: String,
    pub engine: String,
    pub engine_version: String,
    pub workload: String,
    pub profile: String,
    pub repetitions: usize,
    pub valid_repetitions: usize,
    pub failed_repetitions: usize,
    pub ops_median: f64,
    pub ops_mean: f64,
    pub ops_stddev: f64,
    pub ops_min: f64,
    pub ops_max: f64,
    pub ops_cv: f64,
    pub mb_s_median: f64,
    pub mb_s_mean: f64,
    pub mb_s_stddev: f64,
    pub mb_s_min: f64,
    pub mb_s_max: f64,
    pub mb_s_cv: f64,
    pub entries_s_median: f64,
    pub entries_s_mean: f64,
    /// Median across repetitions of each repetition's Avg/P50/P95/P99/Max.
    pub avg_us_median: f64,
    pub p50_us_median: f64,
    pub p95_us_median: f64,
    pub p99_us_median: f64,
    pub p99_us_mean: f64,
    pub p99_us_stddev: f64,
    pub max_us_median: f64,
    pub max_us_max: f64,
    /// Quantiles computed over the merged HdrHistogram pooling all samples across valid repetitions.
    pub pooled_avg_us: f64,
    pub pooled_p50_us: f64,
    pub pooled_p95_us: f64,
    pub pooled_p99_us: f64,
    pub pooled_max_us: f64,
    pub post_drain_seconds_median: f64,
    pub validation_status: String,
}

#[derive(Debug)]
pub struct MeasuredRun {
    pub record: RawBenchmarkRecord,
    pub histogram: Histogram<u64>,
    pub validation_details: String,
}

/// Aggregate raw repetition runs per `(engine, workload)`.
/// Failed runs are excluded from performance statistics and flagged in `validation_status`.
pub fn summarize_runs(runs: &[MeasuredRun]) -> Result<Vec<SummaryBenchmarkRecord>> {
    let mut grouped: BTreeMap<(String, String), Vec<&MeasuredRun>> = BTreeMap::new();
    for run in runs {
        grouped
            .entry((run.record.workload.clone(), run.record.engine.clone()))
            .or_default()
            .push(run);
    }

    let mut summaries = Vec::with_capacity(grouped.len());
    for ((_workload, _engine), group) in grouped {
        let first = &group[0].record;
        let total_reps = group.len();
        let valid: Vec<&&MeasuredRun> = group
            .iter()
            .filter(|r| r.record.validation_status == VALIDATION_PASSED && r.record.errors == 0)
            .collect();
        let valid_reps = valid.len();
        let failed_reps = total_reps - valid_reps;

        let validation_status = if failed_reps == 0 {
            VALIDATION_PASSED.to_string()
        } else if valid_reps == 0 {
            VALIDATION_FAILED.to_string()
        } else {
            format!("PARTIAL({valid_reps}/{total_reps})")
        };

        let ops_vals: Vec<f64> = valid.iter().map(|r| r.record.ops_per_sec).collect();
        let mb_vals: Vec<f64> = valid.iter().map(|r| r.record.mb_per_sec).collect();
        let entries_vals: Vec<f64> = valid.iter().map(|r| r.record.entries_per_sec).collect();
        let avg_vals: Vec<f64> = valid.iter().map(|r| r.record.avg_us).collect();
        let p50_vals: Vec<f64> = valid.iter().map(|r| r.record.p50_us).collect();
        let p95_vals: Vec<f64> = valid.iter().map(|r| r.record.p95_us).collect();
        let p99_vals: Vec<f64> = valid.iter().map(|r| r.record.p99_us).collect();
        let max_vals: Vec<f64> = valid.iter().map(|r| r.record.max_us).collect();
        let drain_vals: Vec<f64> = valid.iter().map(|r| r.record.post_drain_seconds).collect();

        let ops_stats = SampleStats::from_values(&ops_vals);
        let mb_stats = SampleStats::from_values(&mb_vals);
        let entries_stats = SampleStats::from_values(&entries_vals);
        let avg_stats = SampleStats::from_values(&avg_vals);
        let p50_stats = SampleStats::from_values(&p50_vals);
        let p95_stats = SampleStats::from_values(&p95_vals);
        let p99_stats = SampleStats::from_values(&p99_vals);
        let max_stats = SampleStats::from_values(&max_vals);
        let drain_stats = SampleStats::from_values(&drain_vals);

        let mut pooled = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)?;
        pooled.auto(true);
        for run in &valid {
            pooled.add(&run.histogram)?;
        }
        let pooled_us = histogram_summary_us(&pooled);

        summaries.push(SummaryBenchmarkRecord {
            run_id: first.run_id.clone(),
            engine: first.engine.clone(),
            engine_version: first.engine_version.clone(),
            workload: first.workload.clone(),
            profile: first.profile.clone(),
            repetitions: total_reps,
            valid_repetitions: valid_reps,
            failed_repetitions: failed_reps,
            ops_median: ops_stats.median,
            ops_mean: ops_stats.mean,
            ops_stddev: ops_stats.stddev,
            ops_min: ops_stats.min,
            ops_max: ops_stats.max,
            ops_cv: ops_stats.cv,
            mb_s_median: mb_stats.median,
            mb_s_mean: mb_stats.mean,
            mb_s_stddev: mb_stats.stddev,
            mb_s_min: mb_stats.min,
            mb_s_max: mb_stats.max,
            mb_s_cv: mb_stats.cv,
            entries_s_median: entries_stats.median,
            entries_s_mean: entries_stats.mean,
            avg_us_median: avg_stats.median,
            p50_us_median: p50_stats.median,
            p95_us_median: p95_stats.median,
            p99_us_median: p99_stats.median,
            p99_us_mean: p99_stats.mean,
            p99_us_stddev: p99_stats.stddev,
            max_us_median: max_stats.median,
            max_us_max: max_stats.max,
            pooled_avg_us: pooled_us.avg_us,
            pooled_p50_us: pooled_us.p50_us,
            pooled_p95_us: pooled_us.p95_us,
            pooled_p99_us: pooled_us.p99_us,
            pooled_max_us: pooled_us.max_us,
            post_drain_seconds_median: drain_stats.median,
            validation_status,
        });
    }

    Ok(summaries)
}
