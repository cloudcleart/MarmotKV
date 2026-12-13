use std::collections::BTreeMap;
use std::process::Command;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnvironmentInfo {
    pub os: String,
    pub os_version: String,
    pub cpu: String,
    pub cpu_cores: usize,
    pub architecture: String,
    pub physical_memory_bytes: Option<u64>,
    pub physical_memory_gib: Option<f64>,
    pub rust_version: String,
    pub cargo_version: String,
    pub git_commit: String,
    pub git_dirty: bool,
    pub build_profile: String,
    pub engine_versions: BTreeMap<String, String>,
}

impl EnvironmentInfo {
    pub fn collect(engine_versions: BTreeMap<String, String>) -> Self {
        let os = std::env::consts::OS.to_string();
        let architecture = std::env::consts::ARCH.to_string();
        let cpu_cores = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1);
        let os_version = cmd_output("uname", &["-sr"]).unwrap_or_else(|| "unknown".to_string());
        let cpu = detect_cpu_model();
        let physical_memory_bytes = detect_physical_memory_bytes();
        let physical_memory_gib =
            physical_memory_bytes.map(|b| (b as f64) / (1024.0 * 1024.0 * 1024.0));
        let rust_version =
            cmd_output("rustc", &["--version"]).unwrap_or_else(|| "unknown".to_string());
        let cargo_version =
            cmd_output("cargo", &["--version"]).unwrap_or_else(|| "unknown".to_string());
        let git_commit = cmd_output("git", &["rev-parse", "--short=12", "HEAD"])
            .unwrap_or_else(|| "unknown".to_string());
        let git_dirty = cmd_output("git", &["status", "--porcelain"])
            .map(|s| !s.is_empty())
            .unwrap_or(false);
        let build_profile = if cfg!(debug_assertions) {
            "debug".to_string()
        } else {
            "release".to_string()
        };

        Self {
            os,
            os_version,
            cpu,
            cpu_cores,
            architecture,
            physical_memory_bytes,
            physical_memory_gib,
            rust_version,
            cargo_version,
            git_commit,
            git_dirty,
            build_profile,
            engine_versions,
        }
    }
}

fn cmd_output(program: &str, args: &[&str]) -> Option<String> {
    let output = Command::new(program).args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if text.is_empty() { None } else { Some(text) }
}

fn detect_cpu_model() -> String {
    #[cfg(target_os = "macos")]
    {
        if let Some(model) = cmd_output("sysctl", &["-n", "machdep.cpu.brand_string"]) {
            return model;
        }
    }
    #[cfg(target_os = "linux")]
    {
        if let Ok(cpuinfo) = std::fs::read_to_string("/proc/cpuinfo") {
            for line in cpuinfo.lines() {
                if let Some(rest) = line.strip_prefix("model name")
                    && let Some((_, val)) = rest.split_once(':')
                {
                    return val.trim().to_string();
                }
            }
        }
    }
    "unknown".to_string()
}

fn detect_physical_memory_bytes() -> Option<u64> {
    #[cfg(target_os = "macos")]
    {
        cmd_output("sysctl", &["-n", "hw.memsize"])?.parse().ok()
    }
    #[cfg(target_os = "linux")]
    {
        let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
        for line in meminfo.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
                return Some(kb * 1024);
            }
        }
        None
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        None
    }
}
