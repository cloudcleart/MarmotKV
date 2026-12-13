use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Result, bail};
use tempfile::tempdir;

use benchmark::config::{
    BenchmarkConfig, CompressionMode, EngineKind, EngineProfileMode, WorkloadKind,
};
use benchmark::engine::factory::EngineFactory;
use benchmark::engine::{KvEngine, ScanVisitor};
use benchmark::metrics::collector::{
    MetricsCollector, compute_entries_per_sec, compute_mb_per_sec, compute_ops_per_sec,
};
use benchmark::metrics::result::{RawBenchmarkRecord, SummaryBenchmarkRecord, VALIDATION_FAILED};
use benchmark::runner::BenchmarkRunner;
use benchmark::workload::execute_workload;
use benchmark::workload::generator::{
    OperationSequence, WorkloadPlan, decode_key, encode_key, existing_key_raw,
    fill_deterministic_value, missing_key_raw, verify_deterministic_value,
};

fn small_config(output_dir: &Path) -> BenchmarkConfig {
    let mut cfg = BenchmarkConfig {
        profile: "test".to_string(),
        num_entries: 200,
        num_operations: 200,
        scan_operations: 40,
        scan_length: 25,
        key_size: 16,
        value_size: 64,
        seed: 42,
        threads: 1,
        repetitions: 1,
        engine_mode: EngineProfileMode::Controlled,
        output_dir: output_dir.to_path_buf(),
        ..Default::default()
    };
    cfg.engine.block_size = Some(4096);
    cfg.engine.memtable_size = Some(1024 * 1024);
    cfg.engine.block_cache_size = Some(4 * 1024 * 1024);
    cfg.engine.compression = Some(CompressionMode::Disabled);
    cfg.engine.kv_separation = Some(false);
    cfg.engine.wal = Some(true);
    cfg.engine.sync_per_write = Some(false);
    cfg.engine.bloom_bits_per_key = Some(10);
    cfg
}

/// 1. Key encoding order matches numeric order and decodes cleanly.
#[test]
fn test_key_encoding_order_and_roundtrip() {
    let values = [0u64, 1, 2, 255, 256, 65535, 1_000_000, u64::MAX / 2];
    let mut encoded: Vec<Vec<u8>> = values
        .iter()
        .map(|&v| {
            let mut buf = vec![0u8; 16];
            encode_key(v, &mut buf);
            assert_eq!(decode_key(&buf).unwrap(), v);
            buf
        })
        .collect();

    let mut sorted = encoded.clone();
    sorted.sort();
    assert_eq!(
        encoded, sorted,
        "Big Endian keys must preserve numeric order"
    );

    // Verify existing vs missing interleaving: 2*i < 2*i+1 < 2*(i+1)
    encoded.clear();
    for i in 0..10u64 {
        let mut even = vec![0u8; 16];
        let mut odd = vec![0u8; 16];
        let mut next_even = vec![0u8; 16];
        encode_key(existing_key_raw(i), &mut even);
        encode_key(missing_key_raw(i), &mut odd);
        encode_key(existing_key_raw(i + 1), &mut next_even);
        assert!(even < odd);
        assert!(odd < next_even);
    }
}

/// 2. Same seed generates identical workload sequences, digests, and values.
#[test]
fn test_same_seed_reproducibility_and_digest() {
    let dir = tempdir().unwrap();
    let cfg1 = small_config(dir.path());
    let cfg2 = small_config(dir.path());

    for wl in WorkloadKind::ALL {
        let p1 = WorkloadPlan::generate(wl, &cfg1).unwrap();
        let p2 = WorkloadPlan::generate(wl, &cfg2).unwrap();
        assert_eq!(
            p1.digest, p2.digest,
            "same seed must yield identical digest for {wl}"
        );
    }

    let mut v1 = vec![0u8; 128];
    let mut v2 = vec![0u8; 128];
    let mut v3 = vec![0u8; 128];
    fill_deterministic_value(100, 42, 0, &mut v1);
    fill_deterministic_value(100, 42, 0, &mut v2);
    fill_deterministic_value(100, 42, 1, &mut v3);
    assert_eq!(v1, v2);
    assert_ne!(
        v1, v3,
        "different version must produce a different verifiable value"
    );
    assert!(
        v1.iter().collect::<BTreeSet<_>>().len() > 16,
        "generated values must not be constant/trivial bytes"
    );
}

/// 3. fillrandom generates a duplicate-free permutation of 0..N.
#[test]
fn test_fillrandom_no_duplicate_keys_permutation() {
    let dir = tempdir().unwrap();
    let cfg = small_config(dir.path());
    let plan = WorkloadPlan::generate(WorkloadKind::FillRandom, &cfg).unwrap();

    let OperationSequence::FillRandom { indices } = plan.sequence else {
        panic!("expected FillRandom plan");
    };
    assert_eq!(indices.len(), cfg.num_entries as usize);
    let unique: BTreeSet<u64> = indices.iter().copied().collect();
    assert_eq!(unique.len(), cfg.num_entries as usize);
    assert_eq!(*unique.first().unwrap(), 0);
    assert_eq!(*unique.last().unwrap(), cfg.num_entries - 1);
    // Should not remain strictly ascending with N=200.
    let ascending: Vec<u64> = (0..cfg.num_entries).collect();
    assert_ne!(indices, ascending);
}

/// 4. readmissing targets never collide with existing even keys and stay strictly within [min, max].
#[test]
fn test_readmissing_never_hits_existing_keys_and_in_range() {
    let dir = tempdir().unwrap();
    let cfg = small_config(dir.path());
    let plan = WorkloadPlan::generate(WorkloadKind::ReadMissing, &cfg).unwrap();

    let OperationSequence::ReadMissing { targets } = plan.sequence else {
        panic!("expected ReadMissing plan");
    };
    let min_existing = existing_key_raw(0);
    let max_existing = existing_key_raw(cfg.num_entries - 1);
    for idx in targets {
        let raw = missing_key_raw(idx);
        assert_eq!(raw % 2, 1, "missing key must be odd");
        assert!(
            raw > min_existing && raw < max_existing,
            "missing key {raw} must lie strictly inside ({min_existing}, {max_existing})"
        );
    }
}

/// 5. scanrandom start positions never exceed N - L so every scan yields full L entries.
#[test]
fn test_scanrandom_never_out_of_bounds() {
    let dir = tempdir().unwrap();
    let cfg = small_config(dir.path());
    let plan = WorkloadPlan::generate(WorkloadKind::ScanRandom, &cfg).unwrap();

    let OperationSequence::ScanRandom {
        starts,
        scan_length,
    } = plan.sequence
    else {
        panic!("expected ScanRandom plan");
    };
    assert_eq!(scan_length, cfg.scan_length);
    for start in starts {
        assert!(
            start + (scan_length as u64) <= cfg.num_entries,
            "scan start {start} + {scan_length} exceeds N={}",
            cfg.num_entries
        );
    }
}

/// 6. Overwrite updates values to the latest version and keeps total distinct keys equal to N.
#[test]
fn test_overwrite_updates_values_and_preserves_count() {
    let out = tempdir().unwrap();
    let mut cfg = small_config(out.path());
    cfg.benchmarks = vec![WorkloadKind::Overwrite];
    let runner =
        BenchmarkRunner::new(cfg, vec![EngineKind::MarmotKv], Some("test_ow".into())).unwrap();
    let artifacts = runner.run_all().unwrap();
    assert_eq!(artifacts.raw_records.len(), 1);
    assert_eq!(artifacts.raw_records[0].validation_status, "PASSED");
    assert_eq!(artifacts.raw_records[0].errors, 0);
}

/// 7. OPS, MB/s, and Entries/s calculations match exact formulas.
#[test]
fn test_ops_and_mb_per_sec_calculations() {
    assert!((compute_ops_per_sec(1_000_000, 2.5) - 400_000.0).abs() < 1e-6);
    assert!((compute_mb_per_sec(144_000_000, 2.0) - 72.0).abs() < 1e-6);
    assert!((compute_entries_per_sec(1_000_000, 4.0) - 250_000.0).abs() < 1e-6);
    assert_eq!(compute_ops_per_sec(100, 0.0), 0.0);
    assert_eq!(compute_mb_per_sec(100, 0.0), 0.0);
}

/// 8. HdrHistogram quantile calculations stay within 3-sigfig relative error (< 1%).
#[test]
fn test_hdrhistogram_quantiles_within_tolerance() {
    let mut collector = MetricsCollector::new().unwrap();
    // Record 1..=10_000 microseconds (in nanoseconds).
    for us in 1..=10_000u64 {
        collector.record_ok(us * 1_000, 144);
    }
    let lat = collector.latency_summary_us();
    assert!((lat.avg_us - 5000.5).abs() / 5000.5 < 0.01);
    assert!((lat.p50_us - 5000.0).abs() / 5000.0 < 0.01);
    assert!((lat.p95_us - 9500.0).abs() / 9500.0 < 0.01);
    assert!((lat.p99_us - 9900.0).abs() / 9900.0 < 0.01);
    assert!((lat.max_us - 10_000.0).abs() / 10_000.0 < 0.01);
}

/// 9. CSV output contains all required columns and parses cleanly back into structs.
#[test]
fn test_csv_fields_complete_and_parseable() {
    let out = tempdir().unwrap();
    let mut cfg = small_config(out.path());
    cfg.benchmarks = vec![WorkloadKind::FillSeq, WorkloadKind::ScanRandom];
    let runner =
        BenchmarkRunner::new(cfg, vec![EngineKind::MarmotKv], Some("test_csv".into())).unwrap();
    let artifacts = runner.run_all().unwrap();

    let raw_path = artifacts.run_dir.join("raw.csv");
    let mut rdr = csv::Reader::from_path(&raw_path).unwrap();
    let headers: Vec<String> = rdr.headers().unwrap().iter().map(str::to_string).collect();

    for required in [
        "run_id",
        "timestamp",
        "git_commit",
        "engine",
        "engine_version",
        "workload",
        "profile",
        "repetition",
        "seed",
        "threads",
        "num_entries",
        "operations",
        "key_size",
        "value_size",
        "scan_length",
        "total_bytes",
        "elapsed_seconds",
        "ops_per_sec",
        "mb_per_sec",
        "avg_us",
        "p50_us",
        "p95_us",
        "p99_us",
        "max_us",
        "hits",
        "misses",
        "scanned_entries",
        "entries_per_sec",
        "errors",
        "validation_status",
    ] {
        assert!(
            headers.iter().any(|h| h == required),
            "missing required raw.csv column '{required}'"
        );
    }

    let raw_rows: Vec<RawBenchmarkRecord> = rdr.deserialize().map(|r| r.unwrap()).collect();
    assert_eq!(raw_rows.len(), 2);

    let summary_path = artifacts.run_dir.join("summary.csv");
    let mut srdr = csv::Reader::from_path(&summary_path).unwrap();
    let summary_rows: Vec<SummaryBenchmarkRecord> =
        srdr.deserialize().map(|r| r.unwrap()).collect();
    assert_eq!(summary_rows.len(), 2);
}

/// 10. All enabled engine adapters (MarmotKV, Fjall, RocksDB) satisfy identical KvEngine semantics.
#[test]
fn test_all_adapters_kv_engine_semantics() {
    let available = EngineFactory::available_engines();
    assert!(!available.is_empty());

    for kind in available {
        let dir = tempdir().unwrap();
        let cfg = small_config(dir.path());
        let db_dir = tempdir().unwrap();
        let engine = EngineFactory::open(kind, db_dir.path(), &cfg).unwrap();

        let mut k_buf = vec![0u8; 16];
        let mut v_buf = vec![0u8; 64];
        let mut scratch = vec![0u8; 64];

        // Put & Get
        for i in 0..30u64 {
            let raw = existing_key_raw(i);
            encode_key(raw, &mut k_buf);
            fill_deterministic_value(raw, 42, 0, &mut v_buf);
            engine.put(&k_buf, &v_buf).unwrap();
        }
        for i in 0..30u64 {
            let raw = existing_key_raw(i);
            encode_key(raw, &mut k_buf);
            let got = engine.get(&k_buf).unwrap().expect("key must exist");
            assert!(verify_deterministic_value(raw, 42, 0, &got, &mut scratch));
        }

        // Overwrite
        encode_key(existing_key_raw(5), &mut k_buf);
        fill_deterministic_value(existing_key_raw(5), 42, 99, &mut v_buf);
        engine.put(&k_buf, &v_buf).unwrap();
        let got = engine.get(&k_buf).unwrap().unwrap();
        assert!(verify_deterministic_value(
            existing_key_raw(5),
            42,
            99,
            &got,
            &mut scratch
        ));

        // Delete
        encode_key(existing_key_raw(10), &mut k_buf);
        engine.delete(&k_buf).unwrap();
        assert_eq!(engine.get(&k_buf).unwrap(), None);

        // Missing odd key
        encode_key(missing_key_raw(3), &mut k_buf);
        assert_eq!(engine.get(&k_buf).unwrap(), None);

        // Scan starting at key 2*8 (skips deleted 2*10)
        encode_key(existing_key_raw(8), &mut k_buf);
        let mut scanned_keys = Vec::new();
        let cnt = engine
            .scan(&k_buf, 5, &mut |k, _v| {
                scanned_keys.push(decode_key(k)?);
                Ok(())
            })
            .unwrap();
        assert_eq!(cnt, 5);
        assert_eq!(scanned_keys, vec![16, 18, 22, 24, 26]);

        engine.sync().unwrap();
        engine.close().unwrap();
    }
}

/// 11. Different workloads run in isolated directories with zero shared state leakage.
#[test]
fn test_workload_isolation_between_runs() {
    let out = tempdir().unwrap();
    let data_parent = tempdir().unwrap();
    let mut cfg = small_config(out.path());
    cfg.data_dir = Some(data_parent.path().to_path_buf());
    cfg.benchmarks = vec![
        WorkloadKind::FillSeq,
        WorkloadKind::FillRandom,
        WorkloadKind::ReadMissing,
    ];
    let runner =
        BenchmarkRunner::new(cfg, vec![EngineKind::MarmotKv], Some("test_iso".into())).unwrap();
    let artifacts = runner.run_all().unwrap();
    assert_eq!(artifacts.raw_records.len(), 3);
    assert!(
        artifacts
            .raw_records
            .iter()
            .all(|r| r.validation_status == "PASSED")
    );
    // All isolated DB directories created under data_parent must be cleaned up.
    let remaining: Vec<_> = std::fs::read_dir(data_parent.path()).unwrap().collect();
    assert!(
        remaining.is_empty(),
        "temp DB dirs must be cleaned up after runs"
    );
}

/// 12. Temporary resources created by the benchmark are cleaned up even when a run fails.
#[test]
fn test_temp_resources_cleaned_up_on_error() {
    let out = tempdir().unwrap();
    let data_parent = tempdir().unwrap();
    let mut cfg = small_config(out.path());
    cfg.data_dir = Some(data_parent.path().to_path_buf());
    // Request compression unsupported by MarmotKV so EngineFactory::open fails after tempdir creation.
    cfg.engine.compression = Some(CompressionMode::Lz4);
    cfg.benchmarks = vec![WorkloadKind::FillSeq];

    let runner = BenchmarkRunner::new(
        cfg,
        vec![EngineKind::MarmotKv],
        Some("test_err_cleanup".into()),
    )
    .unwrap();
    let result = runner.run_all();
    assert!(
        result.is_err(),
        "unsupported compression must fail explicitly"
    );

    let remaining: Vec<_> = std::fs::read_dir(data_parent.path()).unwrap().collect();
    assert!(
        remaining.is_empty(),
        "isolated temp dir must be cleaned up even when open/execution fails"
    );
}

/// 13. Invalid parameters and unsupported engine options are rejected explicitly.
#[test]
fn test_invalid_parameters_and_unsupported_engine_options_rejected() {
    let dir = tempdir().unwrap();

    let mut bad = small_config(dir.path());
    bad.key_size = 4;
    assert!(bad.validate().is_err());

    let mut bad = small_config(dir.path());
    bad.value_size = 0;
    assert!(bad.validate().is_err());

    let mut bad = small_config(dir.path());
    bad.threads = 0;
    assert!(bad.validate().is_err());

    let mut bad = small_config(dir.path());
    bad.threads = 4;
    assert!(bad.validate().is_err());

    let mut bad = small_config(dir.path());
    bad.scan_length = bad.num_entries as usize + 1;
    assert!(bad.validate().is_err());

    let mut bad = small_config(dir.path());
    bad.num_entries = 1;
    bad.scan_length = 1;
    bad.benchmarks = vec![WorkloadKind::ReadMissing];
    assert!(bad.validate().is_err());

    // Unsupported engine option on MarmotKV (LZ4 compression) must error, not silently ignore.
    let mut bad_marmot = small_config(dir.path());
    bad_marmot.engine.compression = Some(CompressionMode::Lz4);
    let db_dir = tempdir().unwrap();
    assert!(EngineFactory::open(EngineKind::MarmotKv, db_dir.path(), &bad_marmot).is_err());

    // Unsupported engine option on Fjall (wal=false) must error, not silently ignore.
    #[cfg(feature = "fjall")]
    {
        let mut bad_fjall = small_config(dir.path());
        bad_fjall.engine.wal = Some(false);
        let db_dir = tempdir().unwrap();
        assert!(EngineFactory::open(EngineKind::Fjall, db_dir.path(), &bad_fjall).is_err());
    }
}

struct FailingEngine {
    fail_after: usize,
    calls: AtomicUsize,
    data: parking_lot_or_std::Mutex<HashMap<Vec<u8>, Vec<u8>>>,
}

mod parking_lot_or_std {
    pub use std::sync::Mutex;
}

impl KvEngine for FailingEngine {
    fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        if n >= self.fail_after {
            bail!("injected I/O write failure");
        }
        self.data
            .lock()
            .unwrap()
            .insert(key.to_vec(), value.to_vec());
        Ok(())
    }

    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        if n >= self.fail_after {
            bail!("injected I/O read failure");
        }
        Ok(self.data.lock().unwrap().get(key).cloned())
    }

    fn delete(&self, key: &[u8]) -> Result<()> {
        self.data.lock().unwrap().remove(key);
        Ok(())
    }

    fn scan(&self, _start_key: &[u8], _limit: usize, _visitor: ScanVisitor<'_>) -> Result<usize> {
        bail!("injected scan failure")
    }

    fn sync(&self) -> Result<()> {
        Ok(())
    }

    fn close(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

/// 14. Engine errors are counted and force validation failure (never silently ignored).
#[test]
fn test_engine_errors_are_not_ignored() {
    let dir = tempdir().unwrap();
    let mut cfg = small_config(dir.path());
    cfg.num_entries = 20;
    cfg.num_operations = 20;
    cfg.scan_length = 5;

    let failing = FailingEngine {
        fail_after: 5,
        calls: AtomicUsize::new(0),
        data: parking_lot_or_std::Mutex::new(HashMap::new()),
    };
    let plan = WorkloadPlan::generate(WorkloadKind::FillSeq, &cfg).unwrap();
    let exec = execute_workload(&failing, &cfg, &plan).unwrap();
    assert_eq!(exec.collector.failed_ops, 15);
    assert!(!exec.verification.passed);

    // Also verify readrandom marks injected read errors as failed.
    let failing_read = FailingEngine {
        fail_after: 0,
        calls: AtomicUsize::new(0),
        data: parking_lot_or_std::Mutex::new(HashMap::new()),
    };
    let rplan = WorkloadPlan::generate(WorkloadKind::ReadRandom, &cfg).unwrap();
    let rexec = execute_workload(&failing_read, &cfg, &rplan).unwrap();
    assert_eq!(rexec.collector.failed_ops, 20);
    assert!(!rexec.verification.passed);
    assert_ne!(VALIDATION_FAILED, "PASSED");
}
