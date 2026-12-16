//! Latency, memory, disk and I/O measurements.

use std::io;
use std::path::Path;

use hdrhistogram::Histogram;
use serde::Serialize;

/// Per-operation latency recorder (nanoseconds, 3 significant digits).
#[derive(Debug)]
pub struct LatencyRecorder {
    hist: Histogram<u64>,
}

/// Largest latency the histogram can record: one hour. Larger samples are
/// clamped, so the reported max is a lower bound if anything ever hits it.
const MAX_TRACKABLE_NS: u64 = 3_600 * 1_000_000_000;

impl Default for LatencyRecorder {
    fn default() -> Self {
        LatencyRecorder {
            hist: Histogram::new_with_bounds(1, MAX_TRACKABLE_NS, 3)
                .expect("static histogram bounds are valid"),
        }
    }
}

impl LatencyRecorder {
    /// Records one sample.
    #[inline]
    pub fn record(&mut self, nanos: u64) {
        self.hist
            .saturating_record(nanos.clamp(1, MAX_TRACKABLE_NS));
    }

    /// Adds the samples of `other`, such as another thread's recorder.
    pub fn merge(&mut self, other: &LatencyRecorder) {
        self.hist
            .add(&other.hist)
            .expect("all recorders have the same bounds");
    }

    /// Summary statistics, or `None` if nothing was recorded.
    pub fn summary(&self) -> Option<LatencySummary> {
        if self.hist.is_empty() {
            return None;
        }
        let q = |p: f64| self.hist.value_at_quantile(p);
        Some(LatencySummary {
            count: self.hist.len(),
            mean_ns: self.hist.mean(),
            p50_ns: q(0.50),
            p95_ns: q(0.95),
            p99_ns: q(0.99),
            p999_ns: q(0.999),
            max_ns: self.hist.max(),
        })
    }
}

/// Latency percentiles for one operation type.
#[derive(Debug, Clone, Serialize)]
pub struct LatencySummary {
    /// Number of samples.
    pub count: u64,
    /// Arithmetic mean.
    pub mean_ns: f64,
    /// Median.
    pub p50_ns: u64,
    /// 95th percentile.
    pub p95_ns: u64,
    /// 99th percentile.
    pub p99_ns: u64,
    /// 99.9th percentile.
    pub p999_ns: u64,
    /// Maximum.
    pub max_ns: u64,
}

/// Total size of all files under `path`, recursively.
pub fn dir_size_bytes(path: &Path) -> io::Result<u64> {
    let mut total = 0;
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        let ty = entry.file_type()?;
        if ty.is_dir() {
            total += dir_size_bytes(&entry.path())?;
        } else if ty.is_file() {
            total += entry.metadata()?.len();
        }
    }
    Ok(total)
}

/// Bytes written by this process, and what the counter actually measures.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct IoWriteCounter {
    /// Cumulative bytes.
    pub bytes: u64,
    /// Which OS counter produced the number. They are not equivalent:
    /// `linux-proc-io-write_bytes` counts bytes sent to the storage layer
    /// (including mmap writeback); `windows-io-counters-write-transfer`
    /// counts bytes passed to WriteFile, before the page cache, and misses
    /// writes through memory maps.
    pub source: &'static str,
}

/// Peak resident set size of this process, in bytes, if the platform exposes it.
pub fn peak_rss_bytes() -> Option<u64> {
    platform::peak_rss_bytes()
}

/// Cumulative bytes written by this process, if the platform exposes it.
pub fn io_write_bytes() -> Option<IoWriteCounter> {
    platform::io_write_bytes()
}

#[cfg(target_os = "linux")]
mod platform {
    use super::IoWriteCounter;

    fn field(path: &str, name: &str) -> Option<u64> {
        let text = std::fs::read_to_string(path).ok()?;
        let line = text.lines().find(|l| l.starts_with(name))?;
        line[name.len()..].split_whitespace().next()?.parse().ok()
    }

    pub(super) fn peak_rss_bytes() -> Option<u64> {
        // VmHWM is the RSS high-water mark, reported in kB.
        field("/proc/self/status", "VmHWM:").map(|kb| kb * 1024)
    }

    pub(super) fn io_write_bytes() -> Option<IoWriteCounter> {
        let bytes = field("/proc/self/io", "write_bytes:")?;
        Some(IoWriteCounter {
            bytes,
            source: "linux-proc-io-write_bytes",
        })
    }
}

#[cfg(windows)]
mod platform {
    use super::IoWriteCounter;
    use std::ffi::c_void;

    #[repr(C)]
    #[derive(Default)]
    struct ProcessMemoryCounters {
        cb: u32,
        page_fault_count: u32,
        peak_working_set_size: usize,
        working_set_size: usize,
        quota_peak_paged_pool_usage: usize,
        quota_paged_pool_usage: usize,
        quota_peak_non_paged_pool_usage: usize,
        quota_non_paged_pool_usage: usize,
        pagefile_usage: usize,
        peak_pagefile_usage: usize,
    }

    #[repr(C)]
    #[derive(Default)]
    struct IoCounters {
        read_operation_count: u64,
        write_operation_count: u64,
        other_operation_count: u64,
        read_transfer_count: u64,
        write_transfer_count: u64,
        other_transfer_count: u64,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut c_void;
        fn K32GetProcessMemoryInfo(
            process: *mut c_void,
            counters: *mut ProcessMemoryCounters,
            cb: u32,
        ) -> i32;
        fn GetProcessIoCounters(process: *mut c_void, counters: *mut IoCounters) -> i32;
    }

    pub(super) fn peak_rss_bytes() -> Option<u64> {
        let mut c = ProcessMemoryCounters {
            cb: size_of::<ProcessMemoryCounters>() as u32,
            ..Default::default()
        };
        // SAFETY: GetCurrentProcess returns a pseudo-handle that needs no
        // cleanup; `c` is a properly sized, writable PROCESS_MEMORY_COUNTERS.
        let ok = unsafe { K32GetProcessMemoryInfo(GetCurrentProcess(), &mut c, c.cb) };
        (ok != 0).then_some(c.peak_working_set_size as u64)
    }

    pub(super) fn io_write_bytes() -> Option<IoWriteCounter> {
        let mut c = IoCounters::default();
        // SAFETY: pseudo-handle as above; `c` is a writable IO_COUNTERS.
        let ok = unsafe { GetProcessIoCounters(GetCurrentProcess(), &mut c) };
        (ok != 0).then_some(IoWriteCounter {
            bytes: c.write_transfer_count,
            source: "windows-io-counters-write-transfer",
        })
    }
}

#[cfg(not(any(target_os = "linux", windows)))]
mod platform {
    use super::IoWriteCounter;

    pub(super) fn peak_rss_bytes() -> Option<u64> {
        None
    }

    pub(super) fn io_write_bytes() -> Option<IoWriteCounter> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latency_summary_percentiles() {
        let mut r = LatencyRecorder::default();
        assert!(r.summary().is_none());
        for ns in 1..=1000 {
            r.record(ns * 1000);
        }
        let s = r.summary().unwrap();
        assert_eq!(s.count, 1000);
        // 3 significant digits => within 0.1%.
        let close = |got: u64, want: u64| (got as f64 - want as f64).abs() / want as f64 <= 0.001;
        assert!(close(s.p50_ns, 500_000), "p50 {}", s.p50_ns);
        assert!(close(s.p99_ns, 990_000), "p99 {}", s.p99_ns);
        assert!(close(s.max_ns, 1_000_000), "max {}", s.max_ns);
        r.record(u64::MAX); // clamped, must not panic
    }

    #[test]
    fn dir_size_counts_nested_files() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a"), [0u8; 100]).unwrap();
        std::fs::create_dir(dir.path().join("sub")).unwrap();
        std::fs::write(dir.path().join("sub").join("b"), [0u8; 50]).unwrap();
        assert_eq!(dir_size_bytes(dir.path()).unwrap(), 150);
    }

    #[test]
    #[cfg(any(target_os = "linux", windows))]
    fn platform_counters_available() {
        assert!(peak_rss_bytes().unwrap() > 0);
        assert!(io_write_bytes().is_some());
    }
}
