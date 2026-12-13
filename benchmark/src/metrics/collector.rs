use anyhow::{Context, Result};
use hdrhistogram::Histogram;

#[derive(Debug, Clone, Copy)]
pub struct LatencySummaryUs {
    pub avg_us: f64,
    pub p50_us: f64,
    pub p95_us: f64,
    pub p99_us: f64,
    pub max_us: f64,
}

#[derive(Debug)]
pub struct MetricsCollector {
    pub total_ops: u64,
    pub successful_ops: u64,
    pub failed_ops: u64,
    pub total_bytes: u64,
    pub hits: u64,
    pub misses: u64,
    pub scanned_entries: u64,
    histogram: Histogram<u64>,
}

impl MetricsCollector {
    /// Create a collector backed by an auto-resizing HdrHistogram with 3 significant digits
    /// recording latencies in nanoseconds (`[1ns, 60s]` initial bounds).
    pub fn new() -> Result<Self> {
        let mut histogram = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)
            .context("failed to initialize HdrHistogram")?;
        histogram.auto(true);
        Ok(Self {
            total_ops: 0,
            successful_ops: 0,
            failed_ops: 0,
            total_bytes: 0,
            hits: 0,
            misses: 0,
            scanned_entries: 0,
            histogram,
        })
    }

    #[inline]
    fn record_latency(&mut self, dur_ns: u64) {
        let sample = dur_ns.max(1);
        let _ = self.histogram.record(sample);
    }

    #[inline]
    pub fn record_ok(&mut self, dur_ns: u64, logical_bytes: u64) {
        self.total_ops += 1;
        self.successful_ops += 1;
        self.total_bytes += logical_bytes;
        self.record_latency(dur_ns);
    }

    #[inline]
    pub fn record_hit(&mut self, dur_ns: u64, logical_bytes: u64) {
        self.total_ops += 1;
        self.successful_ops += 1;
        self.hits += 1;
        self.total_bytes += logical_bytes;
        self.record_latency(dur_ns);
    }

    #[inline]
    pub fn record_miss(&mut self, dur_ns: u64, logical_bytes: u64) {
        self.total_ops += 1;
        self.successful_ops += 1;
        self.misses += 1;
        self.total_bytes += logical_bytes;
        self.record_latency(dur_ns);
    }

    #[inline]
    pub fn record_miss_as_error(&mut self, dur_ns: u64, logical_bytes: u64) {
        self.total_ops += 1;
        self.failed_ops += 1;
        self.misses += 1;
        self.total_bytes += logical_bytes;
        self.record_latency(dur_ns);
    }

    #[inline]
    pub fn record_unexpected_hit(&mut self, dur_ns: u64, logical_bytes: u64) {
        self.total_ops += 1;
        self.failed_ops += 1;
        self.hits += 1;
        self.total_bytes += logical_bytes;
        self.record_latency(dur_ns);
    }

    #[inline]
    pub fn record_scan_ok(&mut self, dur_ns: u64, logical_bytes: u64, entries: u64) {
        self.total_ops += 1;
        self.successful_ops += 1;
        self.total_bytes += logical_bytes;
        self.scanned_entries += entries;
        self.record_latency(dur_ns);
    }

    #[inline]
    pub fn record_scan_error(&mut self, dur_ns: u64, logical_bytes: u64, entries: u64) {
        self.total_ops += 1;
        self.failed_ops += 1;
        self.total_bytes += logical_bytes;
        self.scanned_entries += entries;
        self.record_latency(dur_ns);
    }

    #[inline]
    pub fn record_error(&mut self, dur_ns: u64) {
        self.total_ops += 1;
        self.failed_ops += 1;
        self.record_latency(dur_ns);
    }

    pub fn histogram(&self) -> &Histogram<u64> {
        &self.histogram
    }

    pub fn latency_summary_us(&self) -> LatencySummaryUs {
        histogram_summary_us(&self.histogram)
    }
}

pub fn histogram_summary_us(hist: &Histogram<u64>) -> LatencySummaryUs {
    if hist.is_empty() {
        return LatencySummaryUs {
            avg_us: 0.0,
            p50_us: 0.0,
            p95_us: 0.0,
            p99_us: 0.0,
            max_us: 0.0,
        };
    }
    LatencySummaryUs {
        avg_us: hist.mean() / 1_000.0,
        p50_us: hist.value_at_quantile(0.50) as f64 / 1_000.0,
        p95_us: hist.value_at_quantile(0.95) as f64 / 1_000.0,
        p99_us: hist.value_at_quantile(0.99) as f64 / 1_000.0,
        max_us: hist.max() as f64 / 1_000.0,
    }
}

/// Compute logical throughput in operations per second (`Total Operations / Elapsed Seconds`).
pub fn compute_ops_per_sec(operations: u64, elapsed_seconds: f64) -> f64 {
    if elapsed_seconds <= 0.0 {
        0.0
    } else {
        operations as f64 / elapsed_seconds
    }
}

/// Compute logical bandwidth in decimal MB/s (`Total Logical Bytes / Elapsed Seconds / 1,000,000`).
pub fn compute_mb_per_sec(total_bytes: u64, elapsed_seconds: f64) -> f64 {
    if elapsed_seconds <= 0.0 {
        0.0
    } else {
        total_bytes as f64 / elapsed_seconds / 1_000_000.0
    }
}

/// Compute scanned entries per second for scan workloads.
pub fn compute_entries_per_sec(scanned_entries: u64, elapsed_seconds: f64) -> f64 {
    if elapsed_seconds <= 0.0 {
        0.0
    } else {
        scanned_entries as f64 / elapsed_seconds
    }
}
