//! Per-interval timeline of a timed run (`--interval-ms`).
//!
//! Each client thread buckets its operations by **completion** time since the
//! timed phase was released, so a long stall shows as empty intervals followed
//! by one slow operation. Threads' recorders are merged at the end. A sampler
//! thread supplies engine gauges; see [`Timeline::build`].

use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};

/// The optional `timeline` field of a report. All arrays are indexed by
/// interval; `ops`, `write_p99_us` and `write_max_us` always have the same
/// length. The engine arrays are omitted for engines without counters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Timeline {
    /// Interval length in milliseconds.
    pub interval_ms: u64,
    /// Operations of any type completed in each interval.
    pub ops: Vec<u64>,
    /// 99th percentile latency of writes (and read-modify-writes) completed in
    /// each interval, microseconds; 0 when there were none.
    pub write_p99_us: Vec<u64>,
    /// Maximum such latency, microseconds; 0 when there were none.
    pub write_max_us: Vec<u64>,
    /// L0 table files at the end of each interval.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub l0_files: Vec<u64>,
    /// Immutable memtables at the end of each interval. Not exposed by the
    /// engine's public stats yet, so currently always omitted.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub imm_memtables: Vec<u64>,
    /// Microseconds of write stall that accrued in each interval.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stall_micros: Vec<u64>,
}

/// One reading of the engine's gauges and counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sample {
    /// L0 table files now.
    pub l0_files: u64,
    /// Cumulative stall microseconds since the engine opened.
    pub stall_micros: u64,
}

/// One client thread's operations, bucketed by interval.
#[derive(Debug)]
pub struct IntervalRecorder {
    interval_ns: u64,
    ops: Vec<u64>,
    writes: Vec<Option<Histogram<u64>>>,
}

fn new_hist() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 3_600 * 1_000_000_000, 2)
        .expect("static histogram bounds are valid")
}

impl IntervalRecorder {
    /// An empty recorder with `interval_ms`-long buckets.
    pub fn new(interval_ms: u64) -> Self {
        IntervalRecorder {
            interval_ns: interval_ms.max(1) * 1_000_000,
            ops: Vec::new(),
            writes: Vec::new(),
        }
    }

    /// Records an operation that completed `completed_ns` after the origin.
    /// `write_latency_ns` is its latency if it counts as a write.
    #[inline]
    pub fn record(&mut self, completed_ns: u64, write_latency_ns: Option<u64>) {
        let idx = (completed_ns / self.interval_ns) as usize;
        if idx >= self.ops.len() {
            self.ops.resize(idx + 1, 0);
            self.writes.resize_with(idx + 1, || None);
        }
        self.ops[idx] += 1;
        if let Some(ns) = write_latency_ns {
            self.writes[idx]
                .get_or_insert_with(new_hist)
                .saturating_record(ns.max(1));
        }
    }

    /// Adds another thread's operations.
    pub fn merge(&mut self, other: &IntervalRecorder) {
        assert_eq!(self.interval_ns, other.interval_ns);
        if other.ops.len() > self.ops.len() {
            self.ops.resize(other.ops.len(), 0);
            self.writes.resize_with(other.ops.len(), || None);
        }
        for (i, n) in other.ops.iter().enumerate() {
            self.ops[i] += n;
        }
        for (i, h) in other.writes.iter().enumerate() {
            if let Some(h) = h {
                self.writes[i]
                    .get_or_insert_with(new_hist)
                    .add(h)
                    .expect("same bounds");
            }
        }
    }

    /// Number of intervals up to the last one with an operation.
    pub fn len(&self) -> usize {
        self.ops.len()
    }

    /// Whether nothing was recorded.
    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }
}

fn us(ns: u64) -> u64 {
    (ns + 500) / 1000
}

impl Timeline {
    /// Builds the report field. `samples[0]` is the reading at the origin and
    /// `samples[i + 1]` the reading at the end of interval `i` (the last one
    /// may be taken early, when the run ended). Pass an empty slice for an
    /// engine without counters. Intervals without a sample reuse the last
    /// gauge and accrue no stall.
    pub fn build(interval_ms: u64, rec: &IntervalRecorder, samples: &[Sample]) -> Timeline {
        let n = rec.ops.len();
        let q = |h: &Option<Histogram<u64>>, f: fn(&Histogram<u64>) -> u64| {
            h.as_ref().map_or(0, |h| us(f(h)))
        };
        let mut t = Timeline {
            interval_ms,
            ops: rec.ops.clone(),
            write_p99_us: rec
                .writes
                .iter()
                .map(|h| q(h, |h| h.value_at_quantile(0.99)))
                .collect(),
            write_max_us: rec.writes.iter().map(|h| q(h, |h| h.max())).collect(),
            l0_files: Vec::new(),
            imm_memtables: Vec::new(),
            stall_micros: Vec::new(),
        };
        if let Some(last) = samples.last() {
            for i in 0..n {
                let end = samples.get(i + 1).unwrap_or(last);
                let start = samples.get(i).unwrap_or(last);
                t.l0_files.push(end.l0_files);
                t.stall_micros
                    .push(end.stall_micros.saturating_sub(start.stall_micros));
            }
        }
        t
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1_000_000;

    #[test]
    fn buckets_by_completion_time_with_empty_intervals_and_late_ops() {
        let mut r = IntervalRecorder::new(100);
        r.record(10 * MS, Some(5_000)); // interval 0
        r.record(99 * MS, None); // interval 0, a read
        // A 400 ms stop: intervals 1..=3 stay empty, then one slow op.
        r.record(450 * MS, Some(400 * MS)); // interval 4
        // Completes long after any nominal end of the run.
        r.record(2_000 * MS, Some(7_000)); // interval 20
        let t = Timeline::build(100, &r, &[]);
        assert_eq!(t.ops.len(), 21);
        assert_eq!(t.ops[0], 2);
        assert_eq!(&t.ops[1..4], &[0, 0, 0]);
        assert_eq!(t.ops[4], 1);
        assert_eq!(t.ops[20], 1);
        assert_eq!(t.write_p99_us[0], 5);
        assert_eq!(t.write_p99_us[2], 0);
        assert!((396_000..=404_000).contains(&t.write_max_us[4]), "{t:?}");
        assert!(t.l0_files.is_empty() && t.stall_micros.is_empty());
    }

    #[test]
    fn merges_across_threads() {
        let mut a = IntervalRecorder::new(100);
        let mut b = IntervalRecorder::new(100);
        a.record(MS, Some(1_000));
        b.record(2 * MS, Some(9_000));
        b.record(350 * MS, Some(2_000));
        a.merge(&b);
        let t = Timeline::build(100, &a, &[]);
        assert_eq!(t.ops, vec![2, 0, 0, 1]);
        assert_eq!(t.write_max_us[0], 9);
        assert_eq!(t.write_max_us[3], 2);
        assert!(!a.is_empty() && a.len() == 4);
    }

    #[test]
    fn engine_samples_become_gauges_and_stall_deltas() {
        let mut r = IntervalRecorder::new(100);
        r.record(250 * MS, None); // three intervals
        let s = |l0, stall| Sample {
            l0_files: l0,
            stall_micros: stall,
        };
        // Origin, then ends of intervals 0 and 1; interval 2 has no sample.
        let t = Timeline::build(100, &r, &[s(1, 100), s(2, 150), s(5, 900)]);
        assert_eq!(t.l0_files, vec![2, 5, 5]);
        assert_eq!(t.stall_micros, vec![50, 750, 0]);
    }
}
