use std::path::PathBuf;
use std::str::FromStr;

use anyhow::{Result, bail};
use clap::Parser;

use benchmark::config::{BenchmarkConfig, EngineKind, WorkloadKind};
use benchmark::engine::factory::EngineFactory;
use benchmark::metrics::result::VALIDATION_PASSED;
use benchmark::runner::BenchmarkRunner;

#[derive(Parser, Debug)]
#[command(
    name = "benchmark",
    about = "Extensible, reproducible LSM-tree storage engine benchmark framework (MarmotKV, Fjall, RocksDB)"
)]
struct Cli {
    /// Storage engine(s) to benchmark: marmotkv, fjall, rocksdb, all, or comma-separated list.
    #[arg(long, default_value = "marmotkv")]
    engine: String,

    /// Path to a TOML benchmark configuration file.
    #[arg(long)]
    config: Option<PathBuf>,

    /// Comma-separated workloads (fillseq,fillrandom,overwrite,readrandom,readmissing,scanrandom).
    #[arg(long)]
    benchmarks: Option<String>,

    /// Number of distinct keys N.
    #[arg(long)]
    num_entries: Option<u64>,

    /// Number of test operations M (for overwrite, readrandom, readmissing).
    #[arg(long)]
    num_operations: Option<u64>,

    /// Number of range scan operations (for scanrandom).
    #[arg(long)]
    scan_operations: Option<u64>,

    /// Number of entries per range scan L.
    #[arg(long)]
    scan_length: Option<usize>,

    /// Key size in bytes (>= 8).
    #[arg(long)]
    key_size: Option<usize>,

    /// Value size in bytes (>= 1).
    #[arg(long)]
    value_size: Option<usize>,

    /// Deterministic random seed.
    #[arg(long)]
    seed: Option<u64>,

    /// Number of worker threads (currently 1).
    #[arg(long)]
    threads: Option<usize>,

    /// Number of repetitions per (engine, workload).
    #[arg(long)]
    repetitions: Option<usize>,

    /// Optional warmup read operations before preloaded workloads.
    #[arg(long)]
    warmup_operations: Option<u64>,

    /// Output root directory for benchmark artifacts.
    #[arg(long)]
    output_dir: Option<PathBuf>,

    /// Optional parent directory for isolated temporary database directories.
    #[arg(long)]
    data_dir: Option<PathBuf>,

    /// Custom run identifier (defaults to UTC timestamp + profile name).
    #[arg(long)]
    run_id: Option<String>,
}

fn parse_engines(spec: &str) -> Result<Vec<EngineKind>> {
    let trimmed = spec.trim();
    if trimmed.eq_ignore_ascii_case("all") {
        let available = EngineFactory::available_engines();
        if available.is_empty() {
            bail!("no storage engines are enabled via Cargo features");
        }
        return Ok(available);
    }

    let mut engines = Vec::new();
    for part in trimmed.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let kind = EngineKind::from_str(part)?;
        if !engines.contains(&kind) {
            engines.push(kind);
        }
    }
    if engines.is_empty() {
        bail!("--engine must specify at least one engine (marmotkv, fjall, rocksdb, or all)");
    }
    Ok(engines)
}

fn parse_workloads(spec: &str) -> Result<Vec<WorkloadKind>> {
    let mut workloads = Vec::new();
    for part in spec.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let wl = WorkloadKind::from_str(part)?;
        if !workloads.contains(&wl) {
            workloads.push(wl);
        }
    }
    if workloads.is_empty() {
        bail!("--benchmarks must specify at least one workload");
    }
    Ok(workloads)
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    let mut config = match &cli.config {
        Some(path) => BenchmarkConfig::from_toml_file(path)?,
        None => BenchmarkConfig::default(),
    };

    if let Some(ref b) = cli.benchmarks {
        config.benchmarks = parse_workloads(b)?;
    }
    if let Some(v) = cli.num_entries {
        config.num_entries = v;
    }
    if let Some(v) = cli.num_operations {
        config.num_operations = v;
    }
    if let Some(v) = cli.scan_operations {
        config.scan_operations = v;
    }
    if let Some(v) = cli.scan_length {
        config.scan_length = v;
    }
    if let Some(v) = cli.key_size {
        config.key_size = v;
    }
    if let Some(v) = cli.value_size {
        config.value_size = v;
    }
    if let Some(v) = cli.seed {
        config.seed = v;
    }
    if let Some(v) = cli.threads {
        config.threads = v;
    }
    if let Some(v) = cli.repetitions {
        config.repetitions = v;
    }
    if let Some(v) = cli.warmup_operations {
        config.warmup_operations = v;
    }
    if let Some(v) = cli.output_dir {
        config.output_dir = v;
    }
    if let Some(v) = cli.data_dir {
        config.data_dir = Some(v);
    }

    config.validate()?;
    let engines = parse_engines(&cli.engine)?;

    let runner = BenchmarkRunner::new(config, engines, cli.run_id)?;
    let artifacts = runner.run_all()?;

    let failed_count = artifacts
        .raw_records
        .iter()
        .filter(|r| r.validation_status != VALIDATION_PASSED || r.errors > 0)
        .count();
    if failed_count > 0 {
        bail!(
            "{failed_count} benchmark run(s) failed correctness validation; see {}/raw.csv",
            artifacts.run_dir.display()
        );
    }

    Ok(())
}
