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
    /// Sleeps taken by write group leaders to pay the proportional write
    /// delay (`Options::delayed_write_rate`). Groups are charged for their
    /// bytes and sleep only once the charges add up to 2 ms, so this is at
    /// most `delayed_groups`.
    pub slowdowns: u64,
    /// Write groups charged a delay because L0 had reached the slowdown
    /// trigger or too many bytes were waiting for compaction.
    pub delayed_groups: u64,
    /// Microseconds of `stall_micros` spent in the sleeps counted by
    /// `slowdowns`.
    pub delay_micros: u64,
    /// Bytes waiting for compaction, as compared with
    /// `Options::soft_pending_compaction_bytes_limit`.
    pub pending_compaction_bytes: u64,
    /// Write groups and flushes that had to block: for a background flush,
    /// or (writes only) for compaction to bring L0 below the stop trigger.
    /// Counted when the wait begins.
    pub stops: u64,
    /// Write groups that wrote entries and were published. Flush requests
    /// and groups that failed or had nothing to write are not counted.
    pub write_groups: u64,
    /// Writers committed by those groups, leaders included. Members rejected
    /// by a conflict check are not counted. Divided by `write_groups`, this
    /// is the mean group size.
    pub grouped_writers: u64,
    /// Those of `write_groups` whose members inserted into the memtable
    /// concurrently.
    pub concurrent_insert_groups: u64,
    /// Nanoseconds followers spent blocked waiting for their leader, both to
    /// be handed their insert and to be told the result. Their own insert
    /// time is not included, nor is the wait of a writer that went on to lead
    /// a group. A follower's waits are added when it receives its result.
    pub follower_wait_nanos: u64,
    /// Nanoseconds leaders spent waiting for their followers' concurrent
    /// memtable inserts to finish, after doing their own.
    pub leader_latch_wait_nanos: u64,
    /// Snapshots alive now (clones count separately).
    pub live_snapshots: usize,
    /// Sequence number of the oldest live snapshot. Compaction keeps every
    /// version a read at it can see.
    pub oldest_snapshot: Option<u64>,
    /// Live blob files (key-value separation).
    pub blob_files: usize,
    /// Bytes in those files, garbage included.
    pub blob_bytes: u64,
    /// Estimated bytes of `blob_bytes` that no table references any more.
    pub blob_garbage_bytes: u64,
    /// Blob file bytes written by flushes and by garbage collection.
    pub blob_bytes_written: u64,
    /// Blob record bytes that compactions read back to rewrite them into
    /// new blob files (or into tables, if now below the threshold).
    pub blob_bytes_relocated: u64,
    /// Compactions picked only to collect blob garbage
    /// (`Options::blob_gc_force_threshold`).
    pub blob_gc_compactions: u64,
    /// Values that point lookups read from blob files. Scans are not
    /// counted.
    pub blob_reads: u64,
}

impl Stats {
    /// Bytes written to logs, tables and blob files per byte of user data.
    pub fn write_amplification(&self) -> Option<f64> {
        let tables: u64 = self.levels.iter().map(|l| l.bytes_written).sum();
        ratio(
            self.wal_bytes_written + tables + self.blob_bytes_written,
            self.user_bytes_written,
        )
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
    pub(crate) delayed_groups: AtomicU64,
    pub(crate) delay_micros: AtomicU64,
    pub(crate) stops: AtomicU64,
    pub(crate) write_groups: AtomicU64,
    pub(crate) grouped_writers: AtomicU64,
    pub(crate) concurrent_insert_groups: AtomicU64,
    pub(crate) follower_wait_nanos: AtomicU64,
    pub(crate) leader_latch_wait_nanos: AtomicU64,
    pub(crate) blob_bytes_written: AtomicU64,
    pub(crate) blob_bytes_relocated: AtomicU64,
    pub(crate) blob_gc_compactions: AtomicU64,
    pub(crate) blob_reads: AtomicU64,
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
            delayed_groups: load(&self.delayed_groups),
            delay_micros: load(&self.delay_micros),
            // Needs the options; `Db::stats` fills it in.
            pending_compaction_bytes: 0,
            stops: load(&self.stops),
            write_groups: load(&self.write_groups),
            grouped_writers: load(&self.grouped_writers),
            concurrent_insert_groups: load(&self.concurrent_insert_groups),
            follower_wait_nanos: load(&self.follower_wait_nanos),
            leader_latch_wait_nanos: load(&self.leader_latch_wait_nanos),
            live_snapshots: snapshots.0,
            oldest_snapshot: snapshots.1,
            blob_files: version.blob_files.len(),
            blob_bytes: version.blob_files.values().map(|b| b.meta.file_size).sum(),
            blob_garbage_bytes: version.blob_files.values().map(|b| b.garbage_bytes).sum(),
            blob_bytes_written: load(&self.blob_bytes_written),
            blob_bytes_relocated: load(&self.blob_bytes_relocated),
            blob_gc_compactions: load(&self.blob_gc_compactions),
            blob_reads: load(&self.blob_reads),
        }
    }
}
