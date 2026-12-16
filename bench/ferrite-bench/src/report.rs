//! Benchmark result records.
//!
//! One run produces one [`Report`], printed for humans and optionally
//! appended as a JSON line to a results file. The JSON carries everything
//! needed to judge whether two numbers are comparable: engine, workload
//! parameters, durability, build profile, git revision and host.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use serde::Serialize;

use crate::Durability;
use crate::metrics::{IoWriteCounter, LatencySummary};
use crate::workload::Workload;

/// Bumped whenever a field changes meaning, so old result files are not
/// silently compared with new ones.
///
/// Version 2 added `threads`; version 1 runs were all single-threaded.
pub const SCHEMA_VERSION: u32 = 2;

/// Everything measured in one run.
#[derive(Debug, Clone, Serialize)]
pub struct Report {
    /// See [`SCHEMA_VERSION`].
    pub schema_version: u32,
    /// Engine name as passed on the command line.
    pub engine: String,
    /// Workload run.
    pub workload: Workload,
    /// Keys preloaded (or key space for fill workloads).
    pub num_keys: u64,
    /// Timed operations executed.
    pub ops: u64,
    /// Key length in bytes.
    pub key_size: usize,
    /// Value length in bytes.
    pub value_size: usize,
    /// Maximum scan length.
    pub scan_len: usize,
    /// Durability requested for timed writes.
    pub durability: Durability,
    /// Seed of the operation generator.
    pub seed: u64,
    /// Client threads issuing the timed operations.
    pub threads: usize,
    /// Whether read-modify-writes ran as transactions (`--txn`). Omitted when
    /// false, which is also what a report without the field means.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub txn: bool,
    /// Commits that failed with a conflict and were retried. Zero without
    /// `--txn`; reports from before the field existed had none.
    pub aborts: u64,
    /// Untimed preload duration, if the workload preloads.
    pub load_secs: Option<f64>,
    /// Wall-clock duration of the timed phase.
    pub elapsed_secs: f64,
    /// `ops / elapsed_secs`.
    pub throughput_ops_per_sec: f64,
    /// Duration of the final flush after the timed phase (not in throughput).
    pub final_flush_secs: f64,
    /// Latency per operation type ("read", "write", "scan", "rmw").
    pub latency: BTreeMap<&'static str, LatencySummary>,
    /// Point reads that found a value, out of `reads_total`. For workloads
    /// that only read preloaded keys these must be equal; a mismatch means
    /// the adapter or engine is broken and the run is invalid.
    pub reads_found: u64,
    /// Point reads issued.
    pub reads_total: u64,
    /// Key + value bytes written by timed operations.
    pub user_bytes_written: u64,
    /// OS-level bytes written during the timed phase and final flush.
    pub io_write: Option<IoWriteCounter>,
    /// `io_write.bytes / user_bytes_written`, when both are non-zero.
    pub write_amplification: Option<f64>,
    /// On-disk size of the data directory after the final flush.
    pub disk_bytes: u64,
    /// Peak resident set size of the whole process (including preload).
    pub peak_rss_bytes: Option<u64>,
    /// Host and build information.
    pub env: EnvInfo,
}

/// Where and how the benchmark binary ran.
#[derive(Debug, Clone, Serialize)]
pub struct EnvInfo {
    /// `std::env::consts::OS`.
    pub os: &'static str,
    /// `std::env::consts::ARCH`.
    pub arch: &'static str,
    /// Logical CPUs available.
    pub cpus: usize,
    /// `release` or `debug`. Debug numbers must never be published.
    pub build_profile: &'static str,
    /// `git rev-parse HEAD` of the working tree, if available.
    pub git_sha: Option<String>,
    /// Whether the working tree had uncommitted changes.
    pub git_dirty: Option<bool>,
    /// Unix timestamp (seconds) at the end of the run.
    pub timestamp_unix: u64,
}

impl EnvInfo {
    /// Collects information about the current host and build.
    pub fn collect() -> Self {
        let git = |args: &[&str]| {
            std::process::Command::new("git")
                .args(args)
                .output()
                .ok()
                .filter(|o| o.status.success())
                .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
        };
        EnvInfo {
            os: std::env::consts::OS,
            arch: std::env::consts::ARCH,
            cpus: std::thread::available_parallelism().map_or(1, |n| n.get()),
            build_profile: if cfg!(debug_assertions) {
                "debug"
            } else {
                "release"
            },
            git_sha: git(&["rev-parse", "HEAD"]),
            git_dirty: git(&["status", "--porcelain"]).map(|s| !s.is_empty()),
            timestamp_unix: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
        }
    }
}

fn human_bytes(b: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = b as f64;
    let mut unit = 0;
    while v >= 1024.0 && unit < UNITS.len() - 1 {
        v /= 1024.0;
        unit += 1;
    }
    format!("{v:.1} {}", UNITS[unit])
}

fn human_ns(ns: u64) -> String {
    match ns {
        0..1_000 => format!("{ns} ns"),
        1_000..1_000_000 => format!("{:.1} us", ns as f64 / 1e3),
        1_000_000..1_000_000_000 => format!("{:.2} ms", ns as f64 / 1e6),
        _ => format!("{:.2} s", ns as f64 / 1e9),
    }
}

impl Report {
    /// Human-readable multi-line summary.
    pub fn to_text(&self) -> String {
        let mut s = String::new();
        let _ = writeln!(
            s,
            "{} / {:?}  keys={} ops={} threads={} value={}B durability={:?} seed={}",
            self.engine,
            self.workload,
            self.num_keys,
            self.ops,
            self.threads,
            self.value_size,
            self.durability,
            self.seed
        );
        if self.env.build_profile == "debug" {
            let _ = writeln!(s, "  WARNING: debug build; these numbers are meaningless");
        }
        if let Some(load) = self.load_secs {
            let _ = writeln!(s, "  preload       {load:.2} s (untimed)");
        }
        let _ = writeln!(
            s,
            "  throughput    {:.0} ops/s over {:.2} s (+{:.2} s final flush)",
            self.throughput_ops_per_sec, self.elapsed_secs, self.final_flush_secs
        );
        if self.txn {
            let _ = writeln!(s, "  txn aborts    {} (retried)", self.aborts);
        }
        for (op, l) in &self.latency {
            let _ = writeln!(
                s,
                "  {op:<6} n={:<9} p50={:<9} p95={:<9} p99={:<9} p99.9={:<9} max={}",
                l.count,
                human_ns(l.p50_ns),
                human_ns(l.p95_ns),
                human_ns(l.p99_ns),
                human_ns(l.p999_ns),
                human_ns(l.max_ns)
            );
        }
        if self.reads_total > 0 {
            let _ = writeln!(
                s,
                "  reads found   {}/{}",
                self.reads_found, self.reads_total
            );
        }
        let _ = writeln!(s, "  disk          {}", human_bytes(self.disk_bytes));
        if let Some(rss) = self.peak_rss_bytes {
            let _ = writeln!(s, "  peak RSS      {}", human_bytes(rss));
        }
        if let (Some(io), Some(wa)) = (self.io_write, self.write_amplification) {
            let _ = writeln!(
                s,
                "  write amp     {wa:.2}x ({} OS / {} user; {})",
                human_bytes(io.bytes),
                human_bytes(self.user_bytes_written),
                io.source
            );
        }
        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn humanize() {
        assert_eq!(human_bytes(512), "512.0 B");
        assert_eq!(human_bytes(1536), "1.5 KiB");
        assert_eq!(human_ns(999), "999 ns");
        assert_eq!(human_ns(1_500), "1.5 us");
        assert_eq!(human_ns(2_500_000), "2.50 ms");
        assert_eq!(human_ns(3_000_000_000), "3.00 s");
    }
}
