use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum EngineKind {
    MarmotKv,
    Fjall,
    RocksDb,
}

impl EngineKind {
    pub const ALL: [EngineKind; 3] = [EngineKind::MarmotKv, EngineKind::Fjall, EngineKind::RocksDb];

    pub fn as_str(self) -> &'static str {
        match self {
            EngineKind::MarmotKv => "marmotkv",
            EngineKind::Fjall => "fjall",
            EngineKind::RocksDb => "rocksdb",
        }
    }

    pub fn display_name(self) -> &'static str {
        match self {
            EngineKind::MarmotKv => "MarmotKV",
            EngineKind::Fjall => "Fjall",
            EngineKind::RocksDb => "RocksDB",
        }
    }
}

impl fmt::Display for EngineKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for EngineKind {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "marmotkv" | "marmot-kv" | "marmot_kv" => Ok(EngineKind::MarmotKv),
            "fjall" => Ok(EngineKind::Fjall),
            "rocksdb" | "rocks-db" | "rocks_db" => Ok(EngineKind::RocksDb),
            other => bail!(
                "unknown engine '{other}'; expected one of: marmotkv, fjall, rocksdb (or 'all')"
            ),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum WorkloadKind {
    /// Bulk load reversed Tranco domain keys in deterministic shuffled order.
    YcsbLoad,
    /// YCSB-A: 50% Read / 50% Update (Zipfian hotspot on Tranco 1M keys).
    YcsbA,
    /// YCSB-B: 95% Read / 5% Update (Zipfian hotspot on Tranco 1M keys).
    YcsbB,
    /// YCSB-C: 100% Read (Zipfian hotspot on Tranco 1M keys).
    YcsbC,
    /// YCSB-D: 95% Read / 5% Insert (Latest distribution on Tranco 1M keys).
    YcsbD,
    /// YCSB-E: 95% Short Range Scan (1..=max_scan_length) / 5% Insert (Zipfian on Tranco 1M keys).
    YcsbE,
    /// YCSB-F: 50% Read / 50% Read-Modify-Write (Zipfian on Tranco 1M keys).
    YcsbF,
    /// Twitter Production Cache Trace cluster052 (92% read / 7% write / 0.8% delete, ~23B key / ~232B val).
    TwitterC52,
    /// Twitter Production Cache Trace cluster048 (53% read / 47% write, ~44B key / ~50B val).
    TwitterC48,
    /// Twitter Production Cache Trace cluster012 (80% write / 20% read, ~44B key / ~1KiB val).
    TwitterC12,
}

impl WorkloadKind {
    pub const YCSB_ALL: [WorkloadKind; 7] = [
        WorkloadKind::YcsbLoad,
        WorkloadKind::YcsbA,
        WorkloadKind::YcsbB,
        WorkloadKind::YcsbC,
        WorkloadKind::YcsbD,
        WorkloadKind::YcsbE,
        WorkloadKind::YcsbF,
    ];

    pub const TWITTER_ALL: [WorkloadKind; 3] = [
        WorkloadKind::TwitterC52,
        WorkloadKind::TwitterC48,
        WorkloadKind::TwitterC12,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            WorkloadKind::YcsbLoad => "ycsb-load",
            WorkloadKind::YcsbA => "ycsb-a",
            WorkloadKind::YcsbB => "ycsb-b",
            WorkloadKind::YcsbC => "ycsb-c",
            WorkloadKind::YcsbD => "ycsb-d",
            WorkloadKind::YcsbE => "ycsb-e",
            WorkloadKind::YcsbF => "ycsb-f",
            WorkloadKind::TwitterC52 => "twitter-c52",
            WorkloadKind::TwitterC48 => "twitter-c48",
            WorkloadKind::TwitterC12 => "twitter-c12",
        }
    }

    pub fn is_ycsb(self) -> bool {
        matches!(
            self,
            WorkloadKind::YcsbLoad
                | WorkloadKind::YcsbA
                | WorkloadKind::YcsbB
                | WorkloadKind::YcsbC
                | WorkloadKind::YcsbD
                | WorkloadKind::YcsbE
                | WorkloadKind::YcsbF
        )
    }

    pub fn is_twitter(self) -> bool {
        matches!(
            self,
            WorkloadKind::TwitterC52 | WorkloadKind::TwitterC48 | WorkloadKind::TwitterC12
        )
    }

    pub fn has_writes(self) -> bool {
        !matches!(self, WorkloadKind::YcsbC)
    }

    pub fn requires_tranco_preload(self) -> bool {
        matches!(
            self,
            WorkloadKind::YcsbA
                | WorkloadKind::YcsbB
                | WorkloadKind::YcsbC
                | WorkloadKind::YcsbD
                | WorkloadKind::YcsbE
                | WorkloadKind::YcsbF
        )
    }
}

impl fmt::Display for WorkloadKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for WorkloadKind {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "ycsb-load" | "ycsb_load" | "load" => Ok(WorkloadKind::YcsbLoad),
            "ycsb-a" | "ycsb_a" => Ok(WorkloadKind::YcsbA),
            "ycsb-b" | "ycsb_b" => Ok(WorkloadKind::YcsbB),
            "ycsb-c" | "ycsb_c" => Ok(WorkloadKind::YcsbC),
            "ycsb-d" | "ycsb_d" => Ok(WorkloadKind::YcsbD),
            "ycsb-e" | "ycsb_e" => Ok(WorkloadKind::YcsbE),
            "ycsb-f" | "ycsb_f" => Ok(WorkloadKind::YcsbF),
            "twitter-c52" | "twitter_c52" | "cluster052" => Ok(WorkloadKind::TwitterC52),
            "twitter-c48" | "twitter_c48" | "cluster048" => Ok(WorkloadKind::TwitterC48),
            "twitter-c12" | "twitter_c12" | "cluster012" => Ok(WorkloadKind::TwitterC12),
            other => bail!(
                "unknown workload '{other}'; expected one of: ycsb-load, ycsb-a..ycsb-f, twitter-c52, twitter-c48, twitter-c12"
            ),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum EngineProfileMode {
    /// Keep each engine's native default configuration (with a documented MarmotKV baseline).
    #[default]
    Default,
    /// Align configurable parameters across engines for controlled comparison.
    Controlled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CompressionMode {
    Disabled,
    Lz4,
    Snappy,
    Zstd,
}

impl CompressionMode {
    pub fn as_str(self) -> &'static str {
        match self {
            CompressionMode::Disabled => "disabled",
            CompressionMode::Lz4 => "lz4",
            CompressionMode::Snappy => "snappy",
            CompressionMode::Zstd => "zstd",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CompactionMode {
    Leveled,
    Tiered,
    None,
}

impl CompactionMode {
    pub fn as_str(self) -> &'static str {
        match self {
            CompactionMode::Leveled => "leveled",
            CompactionMode::Tiered => "tiered",
            CompactionMode::None => "none",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct EngineTuningConfig {
    pub block_size: Option<usize>,
    pub memtable_size: Option<usize>,
    pub block_cache_size: Option<usize>,
    pub compression: Option<CompressionMode>,
    pub kv_separation: Option<bool>,
    pub compaction: Option<CompactionMode>,
    pub wal: Option<bool>,
    pub sync_per_write: Option<bool>,
    pub bloom_bits_per_key: Option<u8>,
    pub background_threads: Option<usize>,
    pub max_write_buffer_number: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BenchmarkConfig {
    #[serde(default = "default_profile")]
    pub profile: String,
    /// Number of Tranco domain entries loaded for YCSB workloads (up to 1,000,000).
    #[serde(default = "default_num_entries")]
    pub num_entries: usize,
    /// Number of measured operations for YCSB A-D/F and max trace requests loaded for Twitter replay.
    #[serde(default = "default_num_operations")]
    pub num_operations: usize,
    /// Number of measured operations for YCSB-E (short range scan + insert).
    #[serde(default = "default_scan_operations")]
    pub scan_operations: usize,
    /// Maximum scan length L for YCSB-E (each scan draws uniform length in 1..=max_scan_length).
    #[serde(default = "default_max_scan_length")]
    pub max_scan_length: usize,
    /// Minimum variable value size in bytes for Tranco + YCSB workloads (>= 16).
    #[serde(default = "default_min_value_size")]
    pub min_value_size: usize,
    /// Maximum variable value size in bytes for Tranco + YCSB workloads (<= 65535).
    #[serde(default = "default_max_value_size")]
    pub max_value_size: usize,
    /// Zipfian skew parameter theta for YCSB workloads (standard YCSB = 0.99).
    #[serde(default = "default_zipf_theta")]
    pub zipf_theta: f64,
    /// Fraction of Twitter trace requests used as untimed warm-in before measuring (0.0..0.9).
    #[serde(default = "default_trace_warmup_fraction")]
    pub trace_warmup_fraction: f64,
    #[serde(default = "default_tranco_path")]
    pub tranco_path: PathBuf,
    #[serde(default = "default_twitter_c52_path")]
    pub twitter_c52_path: PathBuf,
    #[serde(default = "default_twitter_c48_path")]
    pub twitter_c48_path: PathBuf,
    #[serde(default = "default_twitter_c12_path")]
    pub twitter_c12_path: PathBuf,
    #[serde(default = "default_seed")]
    pub seed: u64,
    #[serde(default = "default_threads")]
    pub threads: usize,
    #[serde(default = "default_repetitions")]
    pub repetitions: usize,
    #[serde(default = "default_benchmarks")]
    pub benchmarks: Vec<WorkloadKind>,
    #[serde(default)]
    pub engine_mode: EngineProfileMode,
    #[serde(default)]
    pub engine: EngineTuningConfig,
    #[serde(default = "default_output_dir")]
    pub output_dir: PathBuf,
    #[serde(default)]
    pub data_dir: Option<PathBuf>,
    #[serde(default = "default_stabilize_timeout_secs")]
    pub stabilize_timeout_secs: u64,
}

fn default_profile() -> String {
    "custom".to_string()
}

fn default_num_entries() -> usize {
    10_000
}

fn default_num_operations() -> usize {
    10_000
}

fn default_scan_operations() -> usize {
    2_000
}

fn default_max_scan_length() -> usize {
    100
}

fn default_min_value_size() -> usize {
    64
}

fn default_max_value_size() -> usize {
    512
}

fn default_zipf_theta() -> f64 {
    0.99
}

fn default_trace_warmup_fraction() -> f64 {
    0.20
}

fn default_tranco_path() -> PathBuf {
    PathBuf::from("benchmark/datasets/tranco/top-1m.csv")
}

fn default_twitter_c52_path() -> PathBuf {
    PathBuf::from("benchmark/datasets/twitter/cluster052.csv")
}

fn default_twitter_c48_path() -> PathBuf {
    PathBuf::from("benchmark/datasets/twitter/cluster048.csv")
}

fn default_twitter_c12_path() -> PathBuf {
    PathBuf::from("benchmark/datasets/twitter/cluster012.csv")
}

fn default_seed() -> u64 {
    42
}

fn default_threads() -> usize {
    1
}

fn default_repetitions() -> usize {
    1
}

fn default_benchmarks() -> Vec<WorkloadKind> {
    WorkloadKind::YCSB_ALL.to_vec()
}

fn default_output_dir() -> PathBuf {
    PathBuf::from("benchmark/results")
}

fn default_stabilize_timeout_secs() -> u64 {
    120
}

impl Default for BenchmarkConfig {
    fn default() -> Self {
        Self {
            profile: default_profile(),
            num_entries: default_num_entries(),
            num_operations: default_num_operations(),
            scan_operations: default_scan_operations(),
            max_scan_length: default_max_scan_length(),
            min_value_size: default_min_value_size(),
            max_value_size: default_max_value_size(),
            zipf_theta: default_zipf_theta(),
            trace_warmup_fraction: default_trace_warmup_fraction(),
            tranco_path: default_tranco_path(),
            twitter_c52_path: default_twitter_c52_path(),
            twitter_c48_path: default_twitter_c48_path(),
            twitter_c12_path: default_twitter_c12_path(),
            seed: default_seed(),
            threads: default_threads(),
            repetitions: default_repetitions(),
            benchmarks: default_benchmarks(),
            engine_mode: EngineProfileMode::Controlled,
            engine: EngineTuningConfig::default(),
            output_dir: default_output_dir(),
            data_dir: None,
            stabilize_timeout_secs: default_stabilize_timeout_secs(),
        }
    }
}

impl BenchmarkConfig {
    pub fn from_toml_file(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let content = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read config file '{}'", path.display()))?;
        let config: Self = toml::from_str(&content)
            .with_context(|| format!("failed to parse TOML config '{}'", path.display()))?;
        config.validate()?;
        Ok(config)
    }

    pub fn twitter_trace_path(&self, kind: WorkloadKind) -> Option<&Path> {
        match kind {
            WorkloadKind::TwitterC52 => Some(&self.twitter_c52_path),
            WorkloadKind::TwitterC48 => Some(&self.twitter_c48_path),
            WorkloadKind::TwitterC12 => Some(&self.twitter_c12_path),
            _ => None,
        }
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(self.num_entries > 0, "num_entries must be greater than 0");
        ensure!(
            self.num_operations > 0,
            "num_operations must be greater than 0"
        );
        ensure!(
            self.scan_operations > 0,
            "scan_operations must be greater than 0"
        );
        ensure!(
            self.max_scan_length > 0,
            "max_scan_length must be greater than 0"
        );
        ensure!(
            self.min_value_size >= 16,
            "min_value_size must be >= 16 bytes for verifiable versioned payload headers (got {})",
            self.min_value_size
        );
        ensure!(
            self.max_value_size >= self.min_value_size && self.max_value_size <= 65_535,
            "max_value_size must be within [min_value_size ({}), 65535] (got {})",
            self.min_value_size,
            self.max_value_size
        );
        ensure!(
            self.zipf_theta > 0.0 && self.zipf_theta < 1.0,
            "zipf_theta must be strictly inside (0.0, 1.0) (got {})",
            self.zipf_theta
        );
        ensure!(
            (0.0..0.9).contains(&self.trace_warmup_fraction),
            "trace_warmup_fraction must be within [0.0, 0.9) (got {})",
            self.trace_warmup_fraction
        );
        ensure!(
            self.threads == 1,
            "threads must be 1 in this benchmark version (got {})",
            self.threads
        );
        ensure!(self.repetitions > 0, "repetitions must be greater than 0");
        ensure!(
            !self.benchmarks.is_empty(),
            "benchmarks list must not be empty"
        );
        ensure!(
            self.stabilize_timeout_secs > 0,
            "stabilize_timeout_secs must be greater than 0"
        );

        if let Some(block_size) = self.engine.block_size {
            ensure!(
                (1024..=512 * 1024).contains(&block_size),
                "engine.block_size must be within [1024, 524288] bytes (got {block_size})"
            );
        }
        if let Some(memtable_size) = self.engine.memtable_size {
            ensure!(
                memtable_size >= 64 * 1024 && memtable_size <= u32::MAX as usize,
                "engine.memtable_size must be within [65536, {}] bytes (got {memtable_size})",
                u32::MAX
            );
        }
        if let Some(cache_size) = self.engine.block_cache_size {
            ensure!(
                cache_size >= 4096,
                "engine.block_cache_size must be >= 4096 bytes (got {cache_size})"
            );
        }
        if let Some(bits) = self.engine.bloom_bits_per_key {
            ensure!(
                bits <= 20,
                "engine.bloom_bits_per_key must be <= 20 (got {bits})"
            );
        }
        if let Some(bg) = self.engine.background_threads {
            ensure!(bg >= 1, "engine.background_threads must be >= 1");
        }
        if let Some(max_wb) = self.engine.max_write_buffer_number {
            ensure!(max_wb >= 2, "engine.max_write_buffer_number must be >= 2");
        }

        Ok(())
    }

    pub fn to_toml_string(&self) -> Result<String> {
        toml::to_string_pretty(self).context("failed to serialize config to TOML")
    }
}
