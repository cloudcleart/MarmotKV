use crate::metrics::result::{RawBenchmarkRecord, SummaryBenchmarkRecord};

pub fn print_raw_table(records: &[RawBenchmarkRecord]) {
    println!();
    println!("=== Raw Benchmark Results (Per Repetition) ===");
    println!(
        "{:<10} {:<12} {:>3} {:>10} {:>12} {:>9} {:>9} {:>9} {:>9} {:>9} {:>10} {:<8}",
        "Engine",
        "Workload",
        "Rep",
        "Ops",
        "OPS",
        "MB/s",
        "Avg(us)",
        "P50(us)",
        "P95(us)",
        "P99(us)",
        "Max(us)",
        "Status"
    );
    println!("{}", "-".repeat(122));
    for r in records {
        println!(
            "{:<10} {:<12} {:>3} {:>10} {:>12.1} {:>9.2} {:>9.2} {:>9.2} {:>9.2} {:>9.2} {:>10.1} {:<8}",
            r.engine,
            r.workload,
            r.repetition,
            r.operations,
            r.ops_per_sec,
            r.mb_per_sec,
            r.avg_us,
            r.p50_us,
            r.p95_us,
            r.p99_us,
            r.max_us,
            r.validation_status
        );
    }
}

pub fn print_summary_table(summaries: &[SummaryBenchmarkRecord]) {
    println!();
    println!("=== Aggregated Summary (Median Across Valid Repetitions + Pooled Tail Latency) ===");
    println!(
        "{:<12} {:<10} {:>5} {:>12} {:>7} {:>9} {:>9} {:>9} {:>10} {:>10} {:>12} {:<8}",
        "Workload",
        "Engine",
        "Valid",
        "OPS(med)",
        "CV(%)",
        "MB/s",
        "P50(us)",
        "P95(us)",
        "P99(med)",
        "P99(pool)",
        "Entries/s",
        "Status"
    );
    println!("{}", "-".repeat(125));
    for s in summaries {
        let entries_col = if s.entries_s_median > 0.0 {
            format!("{:.1}", s.entries_s_median)
        } else {
            "-".to_string()
        };
        println!(
            "{:<12} {:<10} {:>2}/{:<2} {:>12.1} {:>7.2} {:>9.2} {:>9.2} {:>9.2} {:>10.2} {:>10.2} {:>12} {:<8}",
            s.workload,
            s.engine,
            s.valid_repetitions,
            s.repetitions,
            s.ops_median,
            s.ops_cv * 100.0,
            s.mb_s_median,
            s.p50_us_median,
            s.p95_us_median,
            s.p99_us_median,
            s.pooled_p99_us,
            entries_col,
            s.validation_status
        );
    }
    println!();
}
