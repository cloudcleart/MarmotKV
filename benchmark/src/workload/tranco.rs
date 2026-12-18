use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

use anyhow::{Context, Result, ensure};

/// Reverse dot-separated domain labels (`api.github.com` -> `com.github.api`)
/// so lexicographic sorting groups domains by TLD/parent domain for realistic LSM prefix compression.
pub fn reverse_domain_key(domain: &str) -> Vec<u8> {
    let trimmed = domain.trim();
    let mut parts: Vec<&str> = trimmed.split('.').collect();
    parts.reverse();
    parts.join(".").into_bytes()
}

/// Load up to `limit` real domains from Tranco `top-1m.csv` (`rank,domain`) and transform each into
/// a reversed-domain key.
pub fn load_tranco_keys(path: &Path, limit: usize) -> Result<Vec<Vec<u8>>> {
    let file = File::open(path).with_context(|| {
        format!(
            "failed to open Tranco dataset '{}'; run benchmark/scripts/download_datasets.sh first",
            path.display()
        )
    })?;
    let reader = BufReader::with_capacity(256 * 1024, file);
    let mut keys = Vec::with_capacity(limit);

    for (line_no, line_res) in reader.lines().enumerate() {
        if keys.len() >= limit {
            break;
        }
        let line = line_res.with_context(|| {
            format!(
                "failed reading line {} of '{}'",
                line_no + 1,
                path.display()
            )
        })?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let domain = match trimmed.split_once(',') {
            Some((_, dom)) => dom.trim(),
            None => trimmed,
        };
        if domain.is_empty() {
            continue;
        }
        keys.push(reverse_domain_key(domain));
    }

    ensure!(
        keys.len() == limit,
        "Tranco dataset '{}' contains only {} domains, but num_entries={} was requested",
        path.display(),
        keys.len(),
        limit
    );
    Ok(keys)
}

/// Generate a unique newly inserted key derived from an existing reversed Tranco domain,
/// preserving realistic prefix locality while never colliding with preloaded keys.
pub fn make_inserted_domain_key(base_key: &[u8], insert_seq: u64) -> Vec<u8> {
    let suffix = format!(".ins.{insert_seq:08}");
    let mut out = Vec::with_capacity(base_key.len() + suffix.len());
    out.extend_from_slice(base_key);
    out.extend_from_slice(suffix.as_bytes());
    out
}
