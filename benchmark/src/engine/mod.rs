pub mod factory;
#[cfg(feature = "fjall")]
pub mod fjall;
#[cfg(feature = "marmotkv")]
pub mod marmotkv;
#[cfg(feature = "rocksdb")]
pub mod rocksdb;

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::Result;
use serde::{Deserialize, Serialize};

use crate::config::EngineKind;

pub type ScanVisitor<'a> = &'a mut dyn FnMut(&[u8], &[u8]) -> Result<()>;

/// Unified storage engine interface shared by all workloads and the runner.
///
/// Design invariants:
/// - `get` returns an owned `Vec<u8>` across all adapters to align value copy/ownership semantics.
/// - `scan` streams entries to a caller-supplied visitor without materializing a full KV vector.
/// - Engine-specific observability and maintenance hooks live in [`EngineDiagnostics`].
pub trait KvEngine: Send {
    fn put(&self, key: &[u8], value: &[u8]) -> Result<()>;

    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;

    fn delete(&self, key: &[u8]) -> Result<()>;

    /// Scan up to `limit` entries starting at or after `start_key` in ascending lexicographic order.
    /// Returns the number of entries visited.
    fn scan(&self, start_key: &[u8], limit: usize, visitor: ScanVisitor<'_>) -> Result<usize>;

    fn sync(&self) -> Result<()>;

    fn close(self: Box<Self>) -> Result<()>;

    fn diagnostics(&self) -> Option<&dyn EngineDiagnostics> {
        None
    }
}

/// Optional engine extension trait for observability, configuration audit, and stabilization.
pub trait EngineDiagnostics: Send {
    fn engine_kind(&self) -> EngineKind;

    fn engine_version(&self) -> String;

    fn effective_config(&self) -> EffectiveEngineConfig;

    /// Flush active write buffers and wait (up to `timeout`) for background flush/compaction to settle.
    fn stabilize(&self, timeout: Duration) -> Result<StabilizationReport>;

    /// Capture a point-in-time snapshot of background flush/compaction backlog without blocking.
    fn backlog_snapshot(&self) -> BacklogSnapshot;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EffectiveEngineConfig {
    pub engine: String,
    pub engine_version: String,
    pub profile_mode: String,
    pub comparability: String,
    pub durability_on_put: String,
    pub parameters: BTreeMap<String, String>,
    pub notes: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BacklogSnapshot {
    pub pending_memtables: Option<usize>,
    pub l0_files: Option<usize>,
    pub total_sst_files: Option<usize>,
    pub active_compactions: Option<usize>,
    pub compaction_pending: Option<bool>,
    pub disk_bytes: Option<u64>,
    pub note: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StabilizationReport {
    pub settled: bool,
    pub elapsed_ms: u64,
    pub backlog_after: BacklogSnapshot,
    pub note: String,
}
