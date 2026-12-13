use std::path::Path;

use anyhow::{Context, Result};

use crate::metrics::result::{RawBenchmarkRecord, SummaryBenchmarkRecord};

pub fn write_raw_csv(path: impl AsRef<Path>, records: &[RawBenchmarkRecord]) -> Result<()> {
    let path = path.as_ref();
    let mut writer = csv::Writer::from_path(path)
        .with_context(|| format!("failed to create raw CSV '{}'", path.display()))?;
    for record in records {
        writer
            .serialize(record)
            .with_context(|| format!("failed to serialize raw record to '{}'", path.display()))?;
    }
    writer.flush()?;
    Ok(())
}

pub fn write_summary_csv(path: impl AsRef<Path>, records: &[SummaryBenchmarkRecord]) -> Result<()> {
    let path = path.as_ref();
    let mut writer = csv::Writer::from_path(path)
        .with_context(|| format!("failed to create summary CSV '{}'", path.display()))?;
    for record in records {
        writer.serialize(record).with_context(|| {
            format!("failed to serialize summary record to '{}'", path.display())
        })?;
    }
    writer.flush()?;
    Ok(())
}
