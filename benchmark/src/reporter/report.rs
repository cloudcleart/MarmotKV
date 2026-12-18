use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;

use anyhow::{Context, Result};

use crate::config::BenchmarkConfig;
use crate::engine::EffectiveEngineConfig;
use crate::env_info::EnvironmentInfo;
use crate::metrics::result::{SummaryBenchmarkRecord, VALIDATION_PASSED};

pub fn write_markdown_report(
    path: impl AsRef<Path>,
    run_id: &str,
    config: &BenchmarkConfig,
    env: &EnvironmentInfo,
    engine_configs: &BTreeMap<String, EffectiveEngineConfig>,
    summaries: &[SummaryBenchmarkRecord],
) -> Result<()> {
    let mut md = String::new();
    let _ = writeln!(md, "# Benchmark Run Report: `{run_id}`\n");

    let _ = writeln!(md, "## 1. Environment & Configuration\n");
    let _ = writeln!(
        md,
        "- **Profile**: `{}` (`{:?}`)",
        config.profile, config.engine_mode
    );
    let _ = writeln!(
        md,
        "- **OS**: {} ({}, {})",
        env.os_version, env.os, env.architecture
    );
    let _ = writeln!(
        md,
        "- **CPU**: {} ({} logical cores)",
        env.cpu, env.cpu_cores
    );
    if let Some(mem) = env.physical_memory_gib {
        let _ = writeln!(md, "- **Memory**: {mem:.1} GiB");
    }
    let _ = writeln!(
        md,
        "- **Rust / Cargo**: `{}` / `{}`",
        env.rust_version, env.cargo_version
    );
    let _ = writeln!(
        md,
        "- **Git Commit**: `{}` (dirty: {}, build: `{}`)",
        env.git_commit, env.git_dirty, env.build_profile
    );
    let _ = writeln!(
        md,
        "- **Dataset & Workload Parameters**: `N = {}`, `M = {}`, `scan_ops = {}`, `max_scan_len = {}`, `val_range = {}..={}B`, `zipf_theta = {:.2}`, `trace_warmup = {:.0}%`, `seed = {}`, `threads = {}`, `repetitions = {}`\n",
        config.num_entries,
        config.num_operations,
        config.scan_operations,
        config.max_scan_length,
        config.min_value_size,
        config.max_value_size,
        config.zipf_theta,
        config.trace_warmup_fraction * 100.0,
        config.seed,
        config.threads,
        config.repetitions
    );

    let _ = writeln!(
        md,
        "## 2. Effective Engine Configurations & Fairness Notes\n"
    );
    for (engine, cfg) in engine_configs {
        let _ = writeln!(
            md,
            "### `{engine}` (`{}`) — Comparability: `{}`\n",
            cfg.engine_version, cfg.comparability
        );
        let _ = writeln!(md, "- **Durability on Put**: {}", cfg.durability_on_put);
        for note in &cfg.notes {
            let _ = writeln!(md, "- {note}");
        }
        let _ = writeln!(md);
    }

    let _ = writeln!(md, "## 3. Summary Results\n");
    let _ = writeln!(
        md,
        "| Workload | Engine | Valid | OPS (Median) | OPS CV | MB/s (Median) | Avg (µs) | P50 (µs) | P95 (µs) | P99 Median (µs) | P99 Pooled (µs) | Max (µs) | Entries/s | Status |"
    );
    let _ = writeln!(
        md,
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|"
    );
    for s in summaries {
        let entries = if s.entries_s_median > 0.0 {
            format!("{:.1}", s.entries_s_median)
        } else {
            "-".to_string()
        };
        let _ = writeln!(
            md,
            "| {} | {} | {}/{} | {:.1} | {:.2}% | {:.2} | {:.2} | {:.2} | {:.2} | {:.2} | {:.2} | {:.1} | {} | {} |",
            s.workload,
            s.engine,
            s.valid_repetitions,
            s.repetitions,
            s.ops_median,
            s.ops_cv * 100.0,
            s.mb_s_median,
            s.avg_us_median,
            s.p50_us_median,
            s.p95_us_median,
            s.p99_us_median,
            s.pooled_p99_us,
            s.max_us_max,
            entries,
            s.validation_status
        );
    }

    let _ = writeln!(
        md,
        "\n> **Latency Quantile Note**: `P99 Median (µs)` is the median of each repetition's P99 latency; `P99 Pooled (µs)` is computed by merging all per-operation HdrHistograms across valid repetitions into a single pooled distribution."
    );

    // Relative throughput comparison table when MarmotKV is present alongside Fjall / RocksDB.
    let mut lookup: BTreeMap<(String, String), &SummaryBenchmarkRecord> = BTreeMap::new();
    let mut workloads = Vec::new();
    for s in summaries {
        if s.validation_status == VALIDATION_PASSED {
            lookup.insert((s.workload.clone(), s.engine.clone()), s);
        }
        if !workloads.contains(&s.workload) {
            workloads.push(s.workload.clone());
        }
    }

    if summaries.iter().any(|s| s.engine == "marmotkv")
        && (summaries.iter().any(|s| s.engine == "fjall")
            || summaries.iter().any(|s| s.engine == "rocksdb"))
    {
        let _ = writeln!(
            md,
            "\n## 4. Relative Throughput Ratios (MarmotKV / Baseline, > 1.0x means MarmotKV is faster)\n"
        );
        let _ = writeln!(
            md,
            "| Workload | MarmotKV OPS | vs Fjall (OPS ratio) | vs RocksDB (OPS ratio) | P99 Ratio vs Fjall (lower is better) | P99 Ratio vs RocksDB (lower is better) |"
        );
        let _ = writeln!(md, "|---|---:|---:|---:|---:|---:|");
        for wl in &workloads {
            if let Some(m) = lookup.get(&(wl.clone(), "marmotkv".to_string())) {
                let vs_fjall_ops = lookup
                    .get(&(wl.clone(), "fjall".to_string()))
                    .map(|f| format!("{:.2}x", m.ops_median / f.ops_median.max(f64::EPSILON)))
                    .unwrap_or_else(|| "-".to_string());
                let vs_rocks_ops = lookup
                    .get(&(wl.clone(), "rocksdb".to_string()))
                    .map(|r| format!("{:.2}x", m.ops_median / r.ops_median.max(f64::EPSILON)))
                    .unwrap_or_else(|| "-".to_string());
                let vs_fjall_p99 = lookup
                    .get(&(wl.clone(), "fjall".to_string()))
                    .map(|f| {
                        format!(
                            "{:.2}x",
                            m.p99_us_median / f.p99_us_median.max(f64::EPSILON)
                        )
                    })
                    .unwrap_or_else(|| "-".to_string());
                let vs_rocks_p99 = lookup
                    .get(&(wl.clone(), "rocksdb".to_string()))
                    .map(|r| {
                        format!(
                            "{:.2}x",
                            m.p99_us_median / r.p99_us_median.max(f64::EPSILON)
                        )
                    })
                    .unwrap_or_else(|| "-".to_string());
                let _ = writeln!(
                    md,
                    "| {} | {:.1} | {} | {} | {} | {} |",
                    wl, m.ops_median, vs_fjall_ops, vs_rocks_ops, vs_fjall_p99, vs_rocks_p99
                );
            }
        }
    }

    let path = path.as_ref();
    std::fs::write(path, md)
        .with_context(|| format!("failed to write markdown report '{}'", path.display()))?;
    Ok(())
}
