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
#[serde(rename_all = "lowercase")]
pub enum WorkloadKind {
    FillSeq,
    FillRandom,
    Overwrite,
    ReadRandom,
    ReadMissing,
    ScanRandom,
}

impl WorkloadKind {
    pub const ALL: [WorkloadKind; 6] = [
        WorkloadKind::FillSeq,
        WorkloadKind::FillRandom,
        WorkloadKind::Overwrite,
        WorkloadKind::ReadRandom,
        WorkloadKind::ReadMissing,
        WorkloadKind::ScanRandom,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            WorkloadKind::FillSeq => "fillseq",
            WorkloadKind::FillRandom => "fillrandom",
            WorkloadKind::Overwrite => "overwrite",
            WorkloadKind::ReadRandom => "readrandom",
            WorkloadKind::ReadMissing => "readmissing",
            WorkloadKind::ScanRandom => "scanrandom",
        }
    }

    pub fn is_write_workload(self) -> bool {
        matches!(
            self,
            WorkloadKind::FillSeq | WorkloadKind::FillRandom | WorkloadKind::Overwrite
        )
    }

    pub fn requires_preload(self) -> bool {
        matches!(
            self,
            WorkloadKind::Overwrite
                | WorkloadKind::ReadRandom
                | WorkloadKind::ReadMissing
                | WorkloadKind::ScanRandom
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
            "fillseq" => Ok(WorkloadKind::FillSeq),
            "fillrandom" => Ok(WorkloadKind::FillRandom),
            "overwrite" => Ok(WorkloadKind::Overwrite),
            "readrandom" => Ok(WorkloadKind::ReadRandom),
            "readmissing" => Ok(WorkloadKind::ReadMissing),
            "scanrandom" => Ok(WorkloadKind::ScanRandom),
            other => bail!(
                "unknown workload '{other}'; expected one of: fillseq, fillrandom, overwrite, readrandom, readmissing, scanrandom"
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
    #[serde(default = "default_num_entries")]
    pub num_entries: u64,
    #[serde(default = "default_num_operations")]
    pub num_operations: u64,
    #[serde(default = "default_scan_operations")]
    pub scan_operations: u64,
    #[serde(default = "default_scan_length")]
    pub scan_length: usize,
    #[serde(default = "default_key_size")]
    pub key_size: usize,
    #[serde(default = "default_value_size")]
    pub value_size: usize,
    #[serde(default = "default_seed")]
    pub seed: u64,
    #[serde(default = "default_threads")]
    pub threads: usize,
    #[serde(default = "default_repetitions")]
    pub repetitions: usize,
    #[serde(default)]
    pub warmup_operations: u64,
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

fn default_num_entries() -> u64 {
    10_000
}

fn default_num_operations() -> u64 {
    10_000
}

fn default_scan_operations() -> u64 {
    1_000
}

fn default_scan_length() -> usize {
    100
}

fn default_key_size() -> usize {
    16
}

fn default_value_size() -> usize {
    128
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
    WorkloadKind::ALL.to_vec()
}

fn default_output_dir() -> PathBuf {
    PathBuf::from("benchmark/results")
}

fn default_stabilize_timeout_secs() -> u64 {
    60
}

impl Default for BenchmarkConfig {
    fn default() -> Self {
        Self {
            profile: default_profile(),
            num_entries: default_num_entries(),
            num_operations: default_num_operations(),
            scan_operations: default_scan_operations(),
            scan_length: default_scan_length(),
            key_size: default_key_size(),
            value_size: default_value_size(),
            seed: default_seed(),
            threads: default_threads(),
            repetitions: default_repetitions(),
            warmup_operations: 0,
            benchmarks: default_benchmarks(),
            engine_mode: EngineProfileMode::Default,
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
        ensure!(self.scan_length > 0, "scan_length must be greater than 0");
        ensure!(
            self.key_size >= 8,
            "key_size must be at least 8 bytes for fixed-width Big Endian key encoding (got {})",
            self.key_size
        );
        ensure!(
            self.key_size <= 65_535,
            "key_size must be <= 65535 bytes (got {})",
            self.key_size
        );
        ensure!(
            self.value_size > 0,
            "value_size must be greater than 0 (empty values are tombstones in MarmotKV)"
        );
        ensure!(
            self.value_size <= 65_535,
            "value_size must be <= 65535 bytes for MarmotKV WAL record format (got {})",
            self.value_size
        );
        ensure!(
            self.threads == 1,
            "threads must be 1 in this benchmark version (got {}); multi-threaded workloads are not yet enabled",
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

        if self.benchmarks.contains(&WorkloadKind::ScanRandom) {
            ensure!(
                (self.scan_length as u64) <= self.num_entries,
                "scan_length ({}) must be <= num_entries ({}) so scanrandom always returns L full entries",
                self.scan_length,
                self.num_entries
            );
        }
        if self.benchmarks.contains(&WorkloadKind::ReadMissing) {
            ensure!(
                self.num_entries >= 2,
                "num_entries ({}) must be >= 2 for readmissing so missing keys stay strictly within [min_key, max_key]",
                self.num_entries
            );
        }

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
