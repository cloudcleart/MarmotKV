use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Result, bail};
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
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
use benchmark::workload::tranco::reverse_domain_key;
use benchmark::workload::zipf::{
    ZipfianGenerator, fill_verifiable_value, fnv1a_bytes, verify_self_describing_value,
    verify_verifiable_value,
};
use benchmark::workload::{WorkloadPlan, execute_workload, prepare_workload};

fn write_tranco_fixture(dir: &Path, count: usize) -> PathBuf {
    let path = dir.join("tranco_fixture.csv");
    let tlds = ["com", "org", "net", "io", "dev", "ai", "edu", "gov"];
    let mut out = String::new();
    for i in 1..=count {
        let tld = tlds[i % tlds.len()];
        out.push_str(&format!("{i},sub{}.site{}.{tld}\n", i % 17, i));
    }
    std::fs::write(&path, out).unwrap();
    path
}

fn write_twitter_fixture(dir: &Path) -> PathBuf {
    let path = dir.join("twitter_fixture.csv");
    let mut out = String::new();
    // 200 ops: mix of set, add, cas, get, gets, delete with variable value sizes
    for i in 0..200u64 {
        let key = format!("ns:user:k{:03}", i % 23);
        match i % 10 {
            0..=2 => out.push_str(&format!(
                "{i},{key},{},{},1,set,300\n",
                key.len(),
                32 + (i % 128)
            )),
            3 => out.push_str(&format!(
                "{i},{key},{},{},1,add,300\n",
                key.len(),
                64 + (i % 64)
            )),
            4 => out.push_str(&format!("{i},{key},{},{},1,cas,300\n", key.len(), 128)),
            5 => out.push_str(&format!("{i},{key},{},0,1,delete,0\n", key.len())),
            6 => out.push_str(&format!("{i},{key},{},0,1,gets,0\n", key.len())),
            _ => out.push_str(&format!("{i},{key},{},0,1,get,0\n", key.len())),
        }
    }
    std::fs::write(&path, out).unwrap();
    path
}

fn fixture_config(dir: &Path, output_dir: &Path) -> BenchmarkConfig {
    let tranco = write_tranco_fixture(dir, 200);
    let twitter = write_twitter_fixture(dir);
    let mut cfg = BenchmarkConfig {
        profile: "test".to_string(),
        num_entries: 200,
        num_operations: 200,
        scan_operations: 40,
        max_scan_length: 20,
        min_value_size: 32,
        max_value_size: 128,
        zipf_theta: 0.99,
        trace_warmup_fraction: 0.25,
        tranco_path: tranco,
        twitter_c52_path: twitter.clone(),
        twitter_c48_path: twitter.clone(),
        twitter_c12_path: twitter,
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

/// 1. Tranco reversed-domain keys group shared parent domains lexicographically.
#[test]
fn test_tranco_reversed_domain_keys() {
    assert_eq!(reverse_domain_key("google.com"), b"com.google");
    assert_eq!(reverse_domain_key("api.github.com"), b"com.github.api");
    assert_eq!(reverse_domain_key("en.wikipedia.org"), b"org.wikipedia.en");
    assert!(reverse_domain_key("api.github.com") < reverse_domain_key("docs.github.com"));
    assert!(reverse_domain_key("docs.github.com") < reverse_domain_key("en.wikipedia.org"));
}

/// 2. Zipfian generator produces genuinely skewed hotspot access and deterministic sequences.
#[test]
fn test_zipfian_skew_and_reproducibility() {
    let zipf = ZipfianGenerator::new(10_000, 0.99);
    let mut rng1 = ChaCha8Rng::seed_from_u64(42);
    let mut rng2 = ChaCha8Rng::seed_from_u64(42);

    let mut top_10_pct_hits = 0usize;
    let total = 20_000usize;
    for _ in 0..total {
        let r1 = zipf.next_rank(&mut rng1);
        let r2 = zipf.next_rank(&mut rng2);
        assert_eq!(r1, r2, "same seed must produce identical Zipfian ranks");
        if r1 < 1_000 {
            top_10_pct_hits += 1;
        }
    }
    // Under theta=0.99 over 10k items, top 10% ranks should receive > 70% of requests.
    assert!(
        top_10_pct_hits as f64 / total as f64 > 0.70,
        "expected strong Zipfian hotspot skew, got {:.2}%",
        100.0 * top_10_pct_hits as f64 / total as f64
    );
}

/// 3. Same seed yields identical digests across all YCSB and Twitter workloads.
#[test]
fn test_same_seed_reproducibility_and_verifiable_values() {
    let dir = tempdir().unwrap();
    let out = tempdir().unwrap();
    let cfg = fixture_config(dir.path(), out.path());

    for &wl in WorkloadKind::YCSB_ALL
        .iter()
        .chain(WorkloadKind::TWITTER_ALL.iter())
    {
        let p1 = WorkloadPlan::generate(wl, &cfg).unwrap();
        let p2 = WorkloadPlan::generate(wl, &cfg).unwrap();
        assert_eq!(p1.digest(), p2.digest(), "digest mismatch for {wl}");
    }

    let kh = fnv1a_bytes(b"com.github.api");
    let mut buf = vec![0u8; 96];
    let mut scratch = Vec::new();
    fill_verifiable_value(kh, 42, 7, &mut buf);
    assert!(verify_verifiable_value(kh, 42, 7, &buf, &mut scratch));
    assert!(!verify_verifiable_value(kh, 42, 8, &buf, &mut scratch));
    assert_eq!(
        verify_self_describing_value(kh, 42, &buf, &mut scratch),
        Some(7)
    );
    assert!(
        buf.iter().collect::<BTreeSet<_>>().len() > 16,
        "values must not be trivial constant bytes"
    );
}

/// 4. All YCSB (Load, A-F) workloads pass end-to-end validation on MarmotKV.
#[test]
fn test_ycsb_all_workloads_end_to_end() {
    let dir = tempdir().unwrap();
    let out = tempdir().unwrap();
    let mut cfg = fixture_config(dir.path(), out.path());
    cfg.benchmarks = WorkloadKind::YCSB_ALL.to_vec();

    let runner =
        BenchmarkRunner::new(cfg, vec![EngineKind::MarmotKv], Some("test_ycsb".into())).unwrap();
    let artifacts = runner.run_all().unwrap();
    assert_eq!(artifacts.raw_records.len(), WorkloadKind::YCSB_ALL.len());
    for rec in &artifacts.raw_records {
        assert_eq!(
            rec.validation_status, "PASSED",
            "workload {} failed",
            rec.workload
        );
        assert_eq!(rec.errors, 0);
    }
}

/// 5. Twitter Cache Trace replay (warm-in + measured gets/sets/deletes + oracle validation) passes.
#[test]
fn test_twitter_trace_replay_with_oracle_validation() {
    let dir = tempdir().unwrap();
    let out = tempdir().unwrap();
    let mut cfg = fixture_config(dir.path(), out.path());
    cfg.benchmarks = vec![WorkloadKind::TwitterC52];

    let runner =
        BenchmarkRunner::new(cfg, vec![EngineKind::MarmotKv], Some("test_twitter".into())).unwrap();
    let artifacts = runner.run_all().unwrap();
    assert_eq!(artifacts.raw_records.len(), 1);
    let rec = &artifacts.raw_records[0];
    assert_eq!(rec.validation_status, "PASSED");
    assert_eq!(rec.errors, 0);
    assert_eq!(rec.operations, 150); // 200 total - 25% warmup = 150 measured
    assert!(
        rec.hits > 0 && rec.misses > 0,
        "trace should exhibit real hits and misses"
    );
}

/// 6. OPS, MB/s, and Entries/s formulas are exact.
#[test]
fn test_ops_and_mb_per_sec_calculations() {
    assert!((compute_ops_per_sec(1_000_000, 2.5) - 400_000.0).abs() < 1e-6);
    assert!((compute_mb_per_sec(144_000_000, 2.0) - 72.0).abs() < 1e-6);
    assert!((compute_entries_per_sec(1_000_000, 4.0) - 250_000.0).abs() < 1e-6);
    assert_eq!(compute_ops_per_sec(100, 0.0), 0.0);
    assert_eq!(compute_mb_per_sec(100, 0.0), 0.0);
}

/// 7. HdrHistogram quantiles stay within 3-sigfig relative error (< 1%).
#[test]
fn test_hdrhistogram_quantiles_within_tolerance() {
    let mut collector = MetricsCollector::new().unwrap();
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

/// 8. CSV artifacts contain all required columns and round-trip cleanly.
#[test]
fn test_csv_fields_complete_and_parseable() {
    let dir = tempdir().unwrap();
    let out = tempdir().unwrap();
    let mut cfg = fixture_config(dir.path(), out.path());
    cfg.benchmarks = vec![WorkloadKind::YcsbA, WorkloadKind::TwitterC52];

    let runner =
        BenchmarkRunner::new(cfg, vec![EngineKind::MarmotKv], Some("test_csv".into())).unwrap();
    let artifacts = runner.run_all().unwrap();

    let raw_path = artifacts.run_dir.join("raw.csv");
    let mut rdr = csv::Reader::from_path(&raw_path).unwrap();
    let raw_rows: Vec<RawBenchmarkRecord> = rdr.deserialize().map(|r| r.unwrap()).collect();
    assert_eq!(raw_rows.len(), 2);

    let summary_path = artifacts.run_dir.join("summary.csv");
    let mut srdr = csv::Reader::from_path(&summary_path).unwrap();
    let summary_rows: Vec<SummaryBenchmarkRecord> =
        srdr.deserialize().map(|r| r.unwrap()).collect();
    assert_eq!(summary_rows.len(), 2);
}

/// 9. All enabled storage engine adapters (MarmotKV, Fjall, RocksDB) satisfy identical KvEngine semantics.
#[test]
fn test_all_adapters_kv_engine_semantics() {
    let available = EngineFactory::available_engines();
    assert!(!available.is_empty());

    let dir = tempdir().unwrap();
    let out = tempdir().unwrap();
    let cfg = fixture_config(dir.path(), out.path());

    for kind in available {
        let db_dir = tempdir().unwrap();
        let engine = EngineFactory::open(kind, db_dir.path(), &cfg).unwrap();

        let keys = [
            b"com.example.a".as_slice(),
            b"com.example.b",
            b"com.example.c",
            b"com.example.d",
        ];
        for (i, k) in keys.iter().enumerate() {
            let v = format!("payload-{i:04}");
            engine.put(k, v.as_bytes()).unwrap();
        }
        assert_eq!(
            engine.get(b"com.example.b").unwrap(),
            Some(b"payload-0001".to_vec())
        );

        // Overwrite & Delete
        engine.put(b"com.example.b", b"updated-0001").unwrap();
        assert_eq!(
            engine.get(b"com.example.b").unwrap(),
            Some(b"updated-0001".to_vec())
        );
        engine.delete(b"com.example.c").unwrap();
        assert_eq!(engine.get(b"com.example.c").unwrap(), None);

        // Streaming scan skips deleted key and preserves ascending order
        let mut scanned = Vec::new();
        let cnt = engine
            .scan(b"com.example.a", 10, &mut |k, _v| {
                scanned.push(k.to_vec());
                Ok(())
            })
            .unwrap();
        assert_eq!(cnt, 3);
        assert_eq!(
            scanned,
            vec![
                b"com.example.a".to_vec(),
                b"com.example.b".to_vec(),
                b"com.example.d".to_vec()
            ]
        );

        engine.sync().unwrap();
        engine.close().unwrap();
    }
}

/// 10. Different workloads run in isolated temp directories and clean up even on error.
#[test]
fn test_isolation_and_temp_cleanup_on_error() {
    let dir = tempdir().unwrap();
    let out = tempdir().unwrap();
    let data_parent = tempdir().unwrap();
    let mut cfg = fixture_config(dir.path(), out.path());
    cfg.data_dir = Some(data_parent.path().to_path_buf());
    cfg.benchmarks = vec![WorkloadKind::YcsbLoad, WorkloadKind::TwitterC52];

    let runner = BenchmarkRunner::new(
        cfg.clone(),
        vec![EngineKind::MarmotKv],
        Some("test_iso".into()),
    )
    .unwrap();
    let artifacts = runner.run_all().unwrap();
    assert!(
        artifacts
            .raw_records
            .iter()
            .all(|r| r.validation_status == "PASSED")
    );
    assert!(
        std::fs::read_dir(data_parent.path())
            .unwrap()
            .next()
            .is_none()
    );

    // Unsupported compression forces open error; temp dir must still be cleaned up.
    cfg.engine.compression = Some(CompressionMode::Lz4);
    let err_runner =
        BenchmarkRunner::new(cfg, vec![EngineKind::MarmotKv], Some("test_err".into())).unwrap();
    assert!(err_runner.run_all().is_err());
    assert!(
        std::fs::read_dir(data_parent.path())
            .unwrap()
            .next()
            .is_none()
    );
}

/// 11. Invalid parameters and unsupported engine options are explicitly rejected.
#[test]
fn test_invalid_parameters_rejected() {
    let dir = tempdir().unwrap();
    let out = tempdir().unwrap();

    let mut bad = fixture_config(dir.path(), out.path());
    bad.zipf_theta = 1.2;
    assert!(bad.validate().is_err());

    let mut bad = fixture_config(dir.path(), out.path());
    bad.min_value_size = 8;
    assert!(bad.validate().is_err());

    let mut bad = fixture_config(dir.path(), out.path());
    bad.trace_warmup_fraction = 0.95;
    assert!(bad.validate().is_err());

    let mut bad = fixture_config(dir.path(), out.path());
    bad.threads = 4;
    assert!(bad.validate().is_err());

    #[cfg(feature = "fjall")]
    {
        let mut bad_fjall = fixture_config(dir.path(), out.path());
        bad_fjall.engine.wal = Some(false);
        let db_dir = tempdir().unwrap();
        assert!(EngineFactory::open(EngineKind::Fjall, db_dir.path(), &bad_fjall).is_err());
    }
}

struct FailingEngine {
    fail_after: usize,
    calls: AtomicUsize,
    data: Mutex<HashMap<Vec<u8>, Vec<u8>>>,
}

impl KvEngine for FailingEngine {
    fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        if self.calls.fetch_add(1, Ordering::SeqCst) >= self.fail_after {
            bail!("injected write failure");
        }
        self.data
            .lock()
            .unwrap()
            .insert(key.to_vec(), value.to_vec());
        Ok(())
    }

    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if self.calls.fetch_add(1, Ordering::SeqCst) >= self.fail_after {
            bail!("injected read failure");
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

/// 12. Engine errors are recorded and fail validation (never ignored).
#[test]
fn test_engine_errors_not_ignored() {
    let dir = tempdir().unwrap();
    let out = tempdir().unwrap();
    let mut cfg = fixture_config(dir.path(), out.path());
    cfg.num_entries = 20;
    cfg.num_operations = 20;

    let failing = FailingEngine {
        fail_after: 5,
        calls: AtomicUsize::new(0),
        data: Mutex::new(HashMap::new()),
    };
    let plan = WorkloadPlan::generate(WorkloadKind::YcsbLoad, &cfg).unwrap();
    let mut prepared = prepare_workload(&failing, &cfg, &plan).unwrap();
    let exec = execute_workload(&failing, &cfg, &plan, &mut prepared).unwrap();
    assert_eq!(exec.collector.failed_ops, 15);
    assert!(!exec.verification.passed);
    assert_ne!(VALIDATION_FAILED, "PASSED");
}
