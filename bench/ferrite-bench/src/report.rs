//! Benchmark result records.
//!
//! One run produces one [`Report`], printed for humans and optionally
//! appended as a JSON line to a results file. The JSON carries everything
//! needed to judge whether two numbers are comparable: engine, workload
//! parameters, durability, build profile, git revision and host.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use serde::{Deserialize, Serialize};

use crate::Durability;
use crate::metrics::{IoWriteCounter, LatencySummary};
use crate::timeline::Timeline;
use crate::workload::Workload;

/// Bumped whenever a field changes meaning, so old result files are not
/// silently compared with new ones.
///
/// Version 2 added `threads`; version 1 runs were all single-threaded.
/// Version 3 added `engine_stats`.
pub const SCHEMA_VERSION: u32 = 3;

fn is_zero(v: &f64) -> bool {
    *v == 0.0
}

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
    /// Fraction of each value that is repeating filler (`--compressibility`).
    /// Omitted when 0.0, which is also what a report without the field means.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub compressibility: f64,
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
    /// Whether the engine was left to finish its background work between the
    /// preload and the timed phase (`--settle`). Omitted when false.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub settle: bool,
    /// FerriteDB options overridden with `--ferrite-opt`. Omitted when empty.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub ferrite_opts: BTreeMap<String, String>,
    /// RocksDB options overridden with `--rocksdb-opt`. Omitted when empty.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub rocksdb_opts: BTreeMap<String, String>,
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
    /// Engine-internal counters for the timed phase, from engines that expose
    /// them (currently only FerriteDB).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub engine_stats: Option<EngineStats>,
    /// Per-interval timeline (`--interval-ms`). Omitted without the flag, so
    /// the schema stays 3.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeline: Option<Timeline>,
    /// Host and build information.
    pub env: EnvInfo,
}

/// An engine's counters at one moment: totals since it was opened, except
/// `files`. Per-level vectors start at L0.
#[derive(Debug, Clone, Default)]
pub struct EngineSnapshot {
    /// Block cache lookups that hit.
    pub block_cache_hits: u64,
    /// Block cache lookups that missed.
    pub block_cache_misses: u64,
    /// Live table files per level.
    pub files: Vec<usize>,
    /// Bytes consumed as compaction input, per level.
    pub bytes_compacted: Vec<u64>,
    /// Point lookups that searched a table, per level.
    pub tables_searched: Vec<u64>,
    /// Point lookups that a bloom filter kept from searching a table, per level.
    pub filter_skips: Vec<u64>,
    /// Microseconds spent delayed or blocked by backpressure.
    pub stall_micros: u64,
    /// Delays from the L0 slowdown trigger.
    pub slowdowns: u64,
    /// Blocking waits for a flush or compaction.
    pub stops: u64,
    /// Published write groups.
    pub write_groups: u64,
    /// Writers committed by those groups.
    pub grouped_writers: u64,
    /// Write groups whose members inserted into the memtable concurrently.
    pub concurrent_insert_groups: u64,
    /// Nanoseconds followers spent blocked waiting for their leader.
    pub follower_wait_nanos: u64,
    /// Nanoseconds leaders spent waiting for followers' memtable inserts.
    pub leader_latch_wait_nanos: u64,
    /// Live blob files (a gauge, not a total).
    pub blob_files: u64,
    /// Bytes in live blob files (a gauge).
    pub blob_bytes: u64,
    /// Estimated unreferenced bytes in live blob files (a gauge).
    pub blob_garbage_bytes: u64,
    /// Blob file bytes written by flushes and garbage collection.
    pub blob_bytes_written: u64,
    /// Blob record bytes that compactions read back to rewrite them.
    pub blob_bytes_relocated: u64,
    /// Key ranges merged in parallel by compactions that were split.
    pub subcompactions: u64,
}

/// What an engine's counters did during the timed phase. All fields are
/// differences between the two snapshots, except the two file counts.
/// Per-level vectors start at L0.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineStats {
    /// Block cache lookups that hit.
    pub block_cache_hits: u64,
    /// Block cache lookups that missed.
    pub block_cache_misses: u64,
    /// Live table files per level when the timed phase started.
    pub files_start: Vec<usize>,
    /// Live table files per level when the timed phase ended.
    pub files_end: Vec<usize>,
    /// Bytes consumed as compaction input, per level.
    pub bytes_compacted: Vec<u64>,
    /// Point lookups that searched a table, per level.
    pub tables_searched: Vec<u64>,
    /// Point lookups that a bloom filter kept from searching a table, per level.
    pub filter_skips: Vec<u64>,
    /// Microseconds spent delayed or blocked by backpressure.
    pub stall_micros: u64,
    /// Delays from the L0 slowdown trigger.
    pub slowdowns: u64,
    /// Blocking waits for a flush or compaction.
    pub stops: u64,
    /// Published write groups.
    pub write_groups: u64,
    /// Writers committed by those groups, leaders included.
    pub grouped_writers: u64,
    /// Write groups whose members inserted into the memtable concurrently.
    pub concurrent_insert_groups: u64,
    /// Nanoseconds followers spent blocked waiting for their leader, summed
    /// over threads.
    pub follower_wait_nanos: u64,
    /// Nanoseconds leaders spent waiting for followers' memtable inserts.
    pub leader_latch_wait_nanos: u64,
    /// Live blob files when the timed phase ended. Zero without
    /// `blob_value_threshold`; absent in older reports.
    #[serde(default)]
    pub blob_files: u64,
    /// Bytes in live blob files when the timed phase ended.
    #[serde(default)]
    pub blob_bytes: u64,
    /// Estimated unreferenced bytes in live blob files when the timed phase
    /// ended (garbage lags behind collection).
    #[serde(default)]
    pub blob_garbage_bytes: u64,
    /// Blob file bytes written during the timed phase (flushes and garbage
    /// collection).
    #[serde(default)]
    pub blob_bytes_written: u64,
    /// Blob record bytes compactions read back to rewrite during the timed
    /// phase.
    #[serde(default)]
    pub blob_bytes_relocated: u64,
    /// Key ranges merged in parallel by compactions that were split. Zero
    /// without `max_subcompactions`; absent in older reports.
    #[serde(default)]
    pub subcompactions: u64,
}

impl EngineStats {
    /// The change from `start` to `end`.
    pub fn between(start: EngineSnapshot, end: EngineSnapshot) -> Self {
        let levels = |before: &[u64], after: &[u64]| {
            let pairs = before.iter().zip(after);
            pairs.map(|(b, a)| a.saturating_sub(*b)).collect()
        };
        EngineStats {
            block_cache_hits: end.block_cache_hits.saturating_sub(start.block_cache_hits),
            block_cache_misses: end
                .block_cache_misses
                .saturating_sub(start.block_cache_misses),
            bytes_compacted: levels(&start.bytes_compacted, &end.bytes_compacted),
            tables_searched: levels(&start.tables_searched, &end.tables_searched),
            filter_skips: levels(&start.filter_skips, &end.filter_skips),
            stall_micros: end.stall_micros.saturating_sub(start.stall_micros),
            slowdowns: end.slowdowns.saturating_sub(start.slowdowns),
            stops: end.stops.saturating_sub(start.stops),
            write_groups: end.write_groups.saturating_sub(start.write_groups),
            grouped_writers: end.grouped_writers.saturating_sub(start.grouped_writers),
            concurrent_insert_groups: end
                .concurrent_insert_groups
                .saturating_sub(start.concurrent_insert_groups),
            follower_wait_nanos: end
                .follower_wait_nanos
                .saturating_sub(start.follower_wait_nanos),
            leader_latch_wait_nanos: end
                .leader_latch_wait_nanos
                .saturating_sub(start.leader_latch_wait_nanos),
            blob_files: end.blob_files,
            blob_bytes: end.blob_bytes,
            blob_garbage_bytes: end.blob_garbage_bytes,
            blob_bytes_written: end
                .blob_bytes_written
                .saturating_sub(start.blob_bytes_written),
            blob_bytes_relocated: end
                .blob_bytes_relocated
                .saturating_sub(start.blob_bytes_relocated),
            subcompactions: end.subcompactions.saturating_sub(start.subcompactions),
            files_start: start.files,
            files_end: end.files,
        }
    }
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
        if self.settle {
            let _ = writeln!(
                s,
                "  settle        waited for background work before timing"
            );
        }
        for (key, value) in &self.ferrite_opts {
            let _ = writeln!(s, "  ferrite-opt   {key}={value}");
        }
        for (key, value) in &self.rocksdb_opts {
            let _ = writeln!(s, "  rocksdb-opt   {key}={value}");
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
    fn engine_stats_round_trip_through_a_report() {
        let start = EngineSnapshot {
            block_cache_hits: 5,
            block_cache_misses: 2,
            files: vec![3, 0],
            bytes_compacted: vec![100, 0],
            tables_searched: vec![7, 1],
            filter_skips: vec![4, 0],
            stall_micros: 10,
            slowdowns: 1,
            stops: 0,
            write_groups: 10,
            grouped_writers: 15,
            concurrent_insert_groups: 2,
            follower_wait_nanos: 100,
            leader_latch_wait_nanos: 40,
            blob_files: 1,
            blob_bytes: 1000,
            blob_garbage_bytes: 10,
            blob_bytes_written: 1000,
            blob_bytes_relocated: 5,
            subcompactions: 4,
        };
        let end = EngineSnapshot {
            block_cache_hits: 25,
            block_cache_misses: 5,
            files: vec![0, 2],
            bytes_compacted: vec![400, 50],
            tables_searched: vec![17, 9],
            filter_skips: vec![4, 6],
            stall_micros: 35,
            slowdowns: 1,
            stops: 2,
            write_groups: 14,
            grouped_writers: 27,
            concurrent_insert_groups: 5,
            follower_wait_nanos: 900,
            leader_latch_wait_nanos: 45,
            blob_files: 3,
            blob_bytes: 5000,
            blob_garbage_bytes: 700,
            blob_bytes_written: 4500,
            blob_bytes_relocated: 105,
            subcompactions: 10,
        };
        let stats = EngineStats::between(start, end);
        assert_eq!(
            stats,
            EngineStats {
                block_cache_hits: 20,
                block_cache_misses: 3,
                files_start: vec![3, 0],
                files_end: vec![0, 2],
                bytes_compacted: vec![300, 50],
                tables_searched: vec![10, 8],
                filter_skips: vec![0, 6],
                stall_micros: 25,
                slowdowns: 0,
                stops: 2,
                write_groups: 4,
                grouped_writers: 12,
                concurrent_insert_groups: 3,
                follower_wait_nanos: 800,
                leader_latch_wait_nanos: 5,
                blob_files: 3,
                blob_bytes: 5000,
                blob_garbage_bytes: 700,
                blob_bytes_written: 3500,
                blob_bytes_relocated: 100,
                subcompactions: 6,
            }
        );

        let mut report = Report {
            schema_version: SCHEMA_VERSION,
            engine: "ferritedb".into(),
            workload: Workload::Readrandom,
            num_keys: 1,
            ops: 1,
            key_size: 16,
            value_size: 1,
            compressibility: 0.0,
            scan_len: 1,
            durability: Durability::Buffered,
            seed: 0,
            threads: 1,
            txn: false,
            settle: false,
            ferrite_opts: BTreeMap::new(),
            rocksdb_opts: BTreeMap::new(),
            aborts: 0,
            load_secs: None,
            elapsed_secs: 1.0,
            throughput_ops_per_sec: 1.0,
            final_flush_secs: 0.0,
            latency: BTreeMap::new(),
            reads_found: 0,
            reads_total: 0,
            user_bytes_written: 0,
            io_write: None,
            write_amplification: None,
            disk_bytes: 0,
            peak_rss_bytes: None,
            engine_stats: Some(stats.clone()),
            timeline: None,
            env: EnvInfo::collect(),
        };
        let json = serde_json::to_string(&report).unwrap();
        let value: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(value["schema_version"], 3);
        let back: EngineStats = serde_json::from_value(value["engine_stats"].clone()).unwrap();
        assert_eq!(back, stats);

        assert!(value.get("compressibility").is_none());
        report.compressibility = 0.25;
        let value = serde_json::to_value(&report).unwrap();
        assert_eq!(value["compressibility"], 0.25);
        assert_eq!(value["schema_version"], 3);

        report.engine_stats = None;
        let value = serde_json::to_value(&report).unwrap();
        assert!(value.get("engine_stats").is_none());
        // The timeline field exists only when it was asked for.
        assert!(value.get("timeline").is_none());
        report.timeline = Some(Timeline {
            interval_ms: 100,
            ops: vec![1],
            write_p99_us: vec![2],
            write_max_us: vec![3],
            l0_files: Vec::new(),
            imm_memtables: Vec::new(),
            stall_micros: Vec::new(),
        });
        let value = serde_json::to_value(&report).unwrap();
        assert_eq!(value["timeline"]["interval_ms"], 100);
        assert!(value["timeline"].get("l0_files").is_none());
        assert_eq!(value["schema_version"], 3);
    }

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
