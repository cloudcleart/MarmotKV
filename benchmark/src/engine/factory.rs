use std::collections::BTreeMap;
use std::path::Path;

use anyhow::Result;
#[cfg(not(all(feature = "marmotkv", feature = "fjall", feature = "rocksdb")))]
use anyhow::bail;

use crate::config::{BenchmarkConfig, EngineKind};
use crate::engine::KvEngine;

pub struct EngineFactory;

impl EngineFactory {
    #[allow(clippy::vec_init_then_push)]
    pub fn available_engines() -> Vec<EngineKind> {
        let mut engines = Vec::new();
        #[cfg(feature = "marmotkv")]
        engines.push(EngineKind::MarmotKv);
        #[cfg(feature = "fjall")]
        engines.push(EngineKind::Fjall);
        #[cfg(feature = "rocksdb")]
        engines.push(EngineKind::RocksDb);
        engines
    }

    pub fn engine_version(kind: EngineKind) -> String {
        match kind {
            EngineKind::MarmotKv => {
                #[cfg(feature = "marmotkv")]
                {
                    crate::engine::marmotkv::MARMOTKV_VERSION.to_string()
                }
                #[cfg(not(feature = "marmotkv"))]
                {
                    "disabled".to_string()
                }
            }
            EngineKind::Fjall => {
                #[cfg(feature = "fjall")]
                {
                    crate::engine::fjall::FJALL_VERSION.to_string()
                }
                #[cfg(not(feature = "fjall"))]
                {
                    "disabled".to_string()
                }
            }
            EngineKind::RocksDb => {
                #[cfg(feature = "rocksdb")]
                {
                    crate::engine::rocksdb::ROCKSDB_VERSION.to_string()
                }
                #[cfg(not(feature = "rocksdb"))]
                {
                    "disabled".to_string()
                }
            }
        }
    }

    pub fn version_map(engines: &[EngineKind]) -> BTreeMap<String, String> {
        engines
            .iter()
            .map(|&e| (e.as_str().to_string(), Self::engine_version(e)))
            .collect()
    }

    pub fn open(
        kind: EngineKind,
        path: &Path,
        config: &BenchmarkConfig,
    ) -> Result<Box<dyn KvEngine>> {
        match kind {
            EngineKind::MarmotKv => {
                #[cfg(feature = "marmotkv")]
                {
                    Ok(Box::new(crate::engine::marmotkv::MarmotKvEngine::open(
                        path, config,
                    )?))
                }
                #[cfg(not(feature = "marmotkv"))]
                {
                    let _ = (path, config);
                    bail!(
                        "engine 'marmotkv' is not enabled in this build; enable feature 'marmotkv'"
                    )
                }
            }
            EngineKind::Fjall => {
                #[cfg(feature = "fjall")]
                {
                    Ok(Box::new(crate::engine::fjall::FjallEngine::open(
                        path, config,
                    )?))
                }
                #[cfg(not(feature = "fjall"))]
                {
                    let _ = (path, config);
                    bail!("engine 'fjall' is not enabled in this build; enable feature 'fjall'")
                }
            }
            EngineKind::RocksDb => {
                #[cfg(feature = "rocksdb")]
                {
                    Ok(Box::new(crate::engine::rocksdb::RocksDbEngine::open(
                        path, config,
                    )?))
                }
                #[cfg(not(feature = "rocksdb"))]
                {
                    let _ = (path, config);
                    bail!("engine 'rocksdb' is not enabled in this build; enable feature 'rocksdb'")
                }
            }
        }
    }
}
