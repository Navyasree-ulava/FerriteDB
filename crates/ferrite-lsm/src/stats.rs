//! Counters for write, read and space amplification, kept since the database
//! was opened. MANIFEST bytes are not counted.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::NUM_LEVELS;
use crate::version_set::Version;

/// One level's size and activity.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LevelStats {
    /// Live table files.
    pub files: usize,
    /// Bytes in those files.
    pub bytes: u64,
    /// Table bytes written into this level by flushes and compactions.
    pub bytes_written: u64,
    /// Table bytes of this level consumed as compaction input.
    pub bytes_compacted: u64,
    /// Files moved into this level without being rewritten.
    pub trivial_moves: u64,
    /// Point lookups that searched a table's data at this level.
    pub tables_searched: u64,
    /// Point lookups that a bloom filter kept from searching a table.
    pub filter_skips: u64,
}

/// A snapshot returned by `Db::stats`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Per level, L0 first.
    pub levels: [LevelStats; NUM_LEVELS],
    /// Key and value bytes the user has written.
    pub user_bytes_written: u64,
    /// Bytes appended to write-ahead logs.
    pub wal_bytes_written: u64,
    /// Point lookups.
    pub gets: u64,
    /// Microseconds write groups and flushes spent delayed or blocked by
    /// backpressure. A wait is added when it ends.
    pub stall_micros: u64,
    /// Write groups delayed because L0 had reached the slowdown trigger.
    pub slowdowns: u64,
    /// Write groups and flushes that had to block: for a background flush,
    /// or (writes only) for compaction to bring L0 below the stop trigger.
    /// Counted when the wait begins.
    pub stops: u64,
    /// Snapshots alive now (clones count separately).
    pub live_snapshots: usize,
    /// Sequence number of the oldest live snapshot. Compaction keeps every
    /// version a read at it can see.
    pub oldest_snapshot: Option<u64>,
}

impl Stats {
    /// Bytes written to logs and tables per byte of user data.
    pub fn write_amplification(&self) -> Option<f64> {
        let tables: u64 = self.levels.iter().map(|l| l.bytes_written).sum();
        ratio(self.wal_bytes_written + tables, self.user_bytes_written)
    }

    /// Tables searched per point lookup. Lookups answered by a memtable count
    /// as zero.
    pub fn read_amplification(&self) -> Option<f64> {
        let searched = self.levels.iter().map(|l| l.tables_searched).sum();
        ratio(searched, self.gets)
    }

    /// Total table bytes relative to the deepest level that has any, which
    /// approximates the size of the live data.
    pub fn space_amplification(&self) -> Option<f64> {
        let total = self.levels.iter().map(|l| l.bytes).sum();
        let deepest = self.levels.iter().rev().find(|l| l.bytes > 0)?;
        ratio(total, deepest.bytes)
    }
}

fn ratio(a: u64, b: u64) -> Option<f64> {
    (b > 0).then(|| a as f64 / b as f64)
}

#[derive(Debug, Default)]
pub(crate) struct LevelCounters {
    pub(crate) bytes_written: AtomicU64,
    pub(crate) bytes_compacted: AtomicU64,
    pub(crate) trivial_moves: AtomicU64,
    pub(crate) tables_searched: AtomicU64,
    pub(crate) filter_skips: AtomicU64,
}

/// The live counters. Atomics, so that reading them never waits for a write.
#[derive(Debug, Default)]
pub(crate) struct Counters {
    pub(crate) levels: [LevelCounters; NUM_LEVELS],
    pub(crate) user_bytes_written: AtomicU64,
    pub(crate) wal_bytes_written: AtomicU64,
    pub(crate) gets: AtomicU64,
    pub(crate) stall_micros: AtomicU64,
    pub(crate) slowdowns: AtomicU64,
    pub(crate) stops: AtomicU64,
}

/// Adds to a counter. They are independent tallies, so order does not matter.
pub(crate) fn add(counter: &AtomicU64, n: u64) {
    counter.fetch_add(n, Ordering::Relaxed);
}

impl Counters {
    /// The counters, with sizes from `version` and the live snapshots'
    /// count and oldest sequence number.
    pub(crate) fn snapshot(&self, version: &Version, snapshots: (usize, Option<u64>)) -> Stats {
        let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
        Stats {
            levels: std::array::from_fn(|i| {
                let c = &self.levels[i];
                LevelStats {
                    files: version.files[i].len(),
                    bytes: version.files[i].iter().map(|f| f.file_size).sum(),
                    bytes_written: load(&c.bytes_written),
                    bytes_compacted: load(&c.bytes_compacted),
                    trivial_moves: load(&c.trivial_moves),
                    tables_searched: load(&c.tables_searched),
                    filter_skips: load(&c.filter_skips),
                }
            }),
            user_bytes_written: load(&self.user_bytes_written),
            wal_bytes_written: load(&self.wal_bytes_written),
            gets: load(&self.gets),
            stall_micros: load(&self.stall_micros),
            slowdowns: load(&self.slowdowns),
            stops: load(&self.stops),
            live_snapshots: snapshots.0,
            oldest_snapshot: snapshots.1,
        }
    }
}
