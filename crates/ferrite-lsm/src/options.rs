//! Database configuration.

pub use ferrite_sstable::CompressionType;
pub use ferrite_wal::RecoveryMode;

/// When a write is acknowledged relative to it reaching stable storage.
///
/// Benchmarks must always report which mode they used: comparing a synced
/// engine against an unsynced one is the most common way benchmark results
/// end up meaningless.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum Durability {
    /// `fsync` the WAL before acknowledging each write (or write group).
    /// Survives power loss.
    #[default]
    Sync,
    /// Write to the OS page cache before acknowledging. Survives a process
    /// crash, but not power loss or a kernel panic.
    Buffered,
    /// Skip the WAL entirely. Writes not yet flushed are lost on a crash and
    /// also when the database is closed; call `Db::flush` to keep them. For
    /// bulk loads that can be redone.
    None,
}

/// Options for opening a database.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Options {
    /// Create the database directory if it does not exist.
    pub create_if_missing: bool,
    /// Fail if the database already exists.
    pub error_if_exists: bool,
    /// Default durability for writes.
    pub durability: Durability,
    /// Memtable size that triggers a flush to L0, in bytes.
    pub write_buffer_size: usize,
    /// Most memtables kept in memory: the active one plus immutable ones
    /// waiting for the background flush. A writer that needs a new memtable
    /// when this many exist waits for a flush to finish. Values below 2 are
    /// treated as 2.
    pub max_write_buffer_number: usize,
    /// Target uncompressed SSTable data block size, in bytes.
    pub block_size: usize,
    /// Bloom filter bits per key; 0 disables filters. 10 gives about a 1%
    /// false-positive rate. Applies to tables written from now on.
    pub bloom_bits_per_key: u32,
    /// Compression for SSTable data blocks; off by default. A block that
    /// does not shrink by at least 12.5% is stored raw. Index and filter
    /// blocks are never compressed. The block cache holds decompressed
    /// blocks, so `block_cache_bytes` counts decompressed bytes.
    ///
    /// Applies to tables written from now on, by flushes and compactions;
    /// existing tables are read as they are, so the setting can be changed
    /// between opens. Builds of FerriteDB from before LZ4 support cannot read
    /// a database that contains LZ4 tables, even after the option has been
    /// turned off again, until no such table remains.
    pub compression: CompressionType,
    /// Block cache capacity in bytes; 0 disables the cache.
    pub block_cache_bytes: usize,
    /// Number of L0 files that triggers compacting them into L1.
    pub level0_file_compaction_trigger: usize,
    /// Number of L0 files at which writes are slowed down, to give
    /// compaction a chance to catch up: write groups are charged for their
    /// bytes at a rate that falls from `delayed_write_rate` at this many
    /// files to a sixteenth of it at `level0_stop_writes_trigger`, and the
    /// leader sleeps off the charge in steps of at least 2 ms (see
    /// `docs/WRITE-LATENCY.md`).
    ///
    /// Opening a database requires `level0_file_compaction_trigger <=
    /// level0_slowdown_writes_trigger <= level0_stop_writes_trigger`, so
    /// raising the compaction trigger past a default means raising these
    /// too. `usize::MAX` turns a trigger off.
    pub level0_slowdown_writes_trigger: usize,
    /// Number of L0 files at which a full memtable is no longer switched:
    /// writes wait until compaction has brought L0 below this. Writes that
    /// still fit in the memtable proceed, and so does `Db::flush`, so L0 can
    /// grow past this by explicit flushes and by memtables that were already
    /// waiting to be flushed. Must be at least 1 and at least
    /// `level0_slowdown_writes_trigger`.
    pub level0_stop_writes_trigger: usize,
    /// Write rate, in bytes per second, allowed when compaction first falls
    /// behind. From `level0_slowdown_writes_trigger` L0 files on, the rate
    /// falls by the same factor with each further file, reaching a sixteenth
    /// of this at `level0_stop_writes_trigger` (with the default triggers,
    /// 0.57 of it at 8 files, 0.33 at 9, and so on). The same rate
    /// applies when the bytes waiting for compaction pass
    /// `soft_pending_compaction_bytes_limit`, falling to a sixteenth at twice
    /// that. Without such pressure, writes are not delayed at all. Must be
    /// at least 1. The default, 16 MiB/s, is RocksDB's.
    pub delayed_write_rate: u64,
    /// Bytes waiting for compaction (all of L0 once it has
    /// `level0_file_compaction_trigger` files, plus each level's bytes over
    /// its limit, the bottom level excepted) above which writes are slowed
    /// as by `delayed_write_rate`. Writes never stop for this, however far
    /// it is exceeded. Must be at least 1; `u64::MAX` turns it off. The
    /// default is 1 GiB, four times the default `max_bytes_for_level_base`.
    pub soft_pending_compaction_bytes_limit: u64,
    /// Size limit of L1 in bytes.
    pub max_bytes_for_level_base: u64,
    /// How many times larger each level below L1 may be than the one above.
    pub level_size_multiplier: u64,
    /// Size at which compaction starts a new output file, in bytes.
    pub target_file_size: u64,
    /// Most SSTables kept open between reads.
    pub max_open_tables: usize,
    /// How WAL damage is handled when recovering.
    pub wal_recovery_mode: RecoveryMode,
    /// Let the members of a write group insert their own batches into the
    /// memtable in parallel, each on its own thread, after the group's single
    /// WAL write. This applies only to groups whose followers' batches total
    /// at least 32 KiB: for smaller ones, waking the followers costs more
    /// than their inserts. Otherwise, and always with the option off, the
    /// group leader inserts the whole group. The results are the same either
    /// way; a group becomes visible to readers only once every member's
    /// insert has finished.
    pub concurrent_memtable_writes: bool,
    /// Key-value separation: when `Some(n)`, a flush moves every value of at
    /// least `n` bytes into a blob file and leaves a small pointer in the
    /// table, so compactions move pointers instead of values. `None` (the
    /// default) keeps every value in the tables. See `docs/KV-SEPARATION.md`.
    ///
    /// Blob files use a newer on-disk format: builds of FerriteDB from before
    /// blob support refuse to open a database while it holds any. `Some(0)`
    /// is rejected.
    ///
    /// The option can be changed between opens. With `None`, existing
    /// pointers keep working and compactions put the values they read back
    /// inline. Once no blob file is left, an older build can open the
    /// database again (after one more open with this build). There is no way
    /// to force this: pointers in the bottom level stay until a compaction
    /// from above happens to overlap their table.
    pub blob_value_threshold: Option<usize>,
    /// Blob garbage collection: every compaction rewrites the values it
    /// keeps that live in the oldest this fraction of blob files (rounded
    /// down) into a new blob file, so that the old files can be deleted.
    /// 0 turns relocation off except for forced compactions; 1 rewrites
    /// every separated value a compaction touches. Must be within `0..=1`.
    /// The default is 0.1. On 2 GB of overwritten 16 KiB values, 0.25
    /// relocated 3.4 GB and was 18% slower than not separating at all, 0.1
    /// was 22% faster, and 0 was 2.2 times faster but kept 27% more disk (see
    /// `bench-results/2026-12-23-windows-nvme-blob-gc-cutoff.md`): lower
    /// trades disk space for speed.
    /// Only applies while `blob_value_threshold` is `Some`; with `None`,
    /// every value a compaction reads goes back inline.
    pub blob_gc_age_cutoff: f64,
    /// Blob garbage collection: once the estimated garbage of one of the
    /// oldest blob files (those within `blob_gc_age_cutoff`, and at least
    /// the oldest one) exceeds this fraction of its size, the tables above
    /// the bottom level that reference it are compacted even if no level is
    /// over its limit, rewriting its values. Must be within `0..=1`; 1 turns
    /// forced compactions off. Only applies while `blob_value_threshold` is
    /// `Some`.
    pub blob_gc_force_threshold: f64,
}

impl Options {
    /// Rejects combinations of options the engine cannot run with.
    pub(crate) fn validate(&self) -> ferrite_core::Result<()> {
        let (compact, slowdown, stop) = (
            self.level0_file_compaction_trigger,
            self.level0_slowdown_writes_trigger,
            self.level0_stop_writes_trigger,
        );
        // A stop that no compaction is due to clear would block for ever.
        if compact > slowdown || slowdown > stop || stop == 0 {
            return Err(ferrite_core::Error::invalid_argument(format!(
                "L0 triggers must satisfy compaction ({compact}) <= slowdown ({slowdown}) \
                 <= stop ({stop}), with stop at least 1"
            )));
        }
        for (name, value) in [
            ("delayed_write_rate", self.delayed_write_rate),
            (
                "soft_pending_compaction_bytes_limit",
                self.soft_pending_compaction_bytes_limit,
            ),
        ] {
            if value == 0 {
                return Err(ferrite_core::Error::invalid_argument(format!(
                    "{name} must be at least 1"
                )));
            }
        }
        if self.blob_value_threshold == Some(0) {
            return Err(ferrite_core::Error::invalid_argument(
                "blob_value_threshold must be at least 1 byte",
            ));
        }
        for (name, ratio) in [
            ("blob_gc_age_cutoff", self.blob_gc_age_cutoff),
            ("blob_gc_force_threshold", self.blob_gc_force_threshold),
        ] {
            // Also rejects NaN.
            if !(0.0..=1.0).contains(&ratio) {
                return Err(ferrite_core::Error::invalid_argument(format!(
                    "{name} must be within 0..=1, not {ratio}"
                )));
            }
        }
        Ok(())
    }
}

impl Default for Options {
    fn default() -> Self {
        Options {
            create_if_missing: true,
            error_if_exists: false,
            durability: Durability::Sync,
            write_buffer_size: 64 * 1024 * 1024,
            max_write_buffer_number: 2,
            block_size: 4 * 1024,
            bloom_bits_per_key: 10,
            compression: CompressionType::None,
            block_cache_bytes: 64 * 1024 * 1024,
            level0_file_compaction_trigger: 4,
            level0_slowdown_writes_trigger: 8,
            level0_stop_writes_trigger: 12,
            delayed_write_rate: 16 * 1024 * 1024,
            soft_pending_compaction_bytes_limit: 1024 * 1024 * 1024,
            max_bytes_for_level_base: 256 * 1024 * 1024,
            level_size_multiplier: 10,
            target_file_size: 32 * 1024 * 1024,
            max_open_tables: 500,
            wal_recovery_mode: RecoveryMode::default(),
            concurrent_memtable_writes: true,
            blob_value_threshold: None,
            blob_gc_age_cutoff: 0.1,
            blob_gc_force_threshold: 0.5,
        }
    }
}
