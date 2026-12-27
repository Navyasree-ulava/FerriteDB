//! The LSM-tree: ties the WAL, memtables and SSTables into a database.
//!
//! # Responsibilities, by phase (Phases 1 to 4 are done)
//!
//! * **Phase 1:** directory layout ([`filename`]), MANIFEST (a log of
//!   `VersionEdit`s describing which SSTables exist at which level), the
//!   `CURRENT` pointer, memtable flush to L0, and recovery: read `CURRENT`,
//!   replay the MANIFEST, then replay WAL files newer than the last flush.
//! * **Phase 2:** leveled compaction, tombstone garbage collection, merging
//!   iterators across memtables and levels, write-amplification accounting.
//! * **Phase 3:** a `SuperVersion` (memtable + immutable
//!   memtables + current version) published with an atomic pointer swap so
//!   reads never take a lock; group commit; one background flush thread and
//!   one background compaction thread (see the `db` module docs for the
//!   locking and shutdown rules); write stalls and backpressure.
//! * **Phase 4:** snapshots ([`Snapshot`]) that pin a
//!   sequence number and keep the versions they can see alive through
//!   compaction (see the `snapshot` module docs), and optimistic
//!   transactions ([`Transaction`]) on top of them.

pub mod batch;
mod blob_cache;
pub mod blob_file;
mod compaction;
mod db;
mod db_iter;
pub mod filename;
mod latch;
mod level_iter;
mod merge;
mod options;
mod repair;
mod scan;
mod snapshot;
mod stats;
mod super_version;
mod table_cache;
mod txn;
pub mod version_edit;
pub mod version_set;

#[cfg(test)]
mod background_tests;
#[cfg(test)]
mod blob_tests;
#[cfg(test)]
mod concurrent_insert_tests;
#[cfg(test)]
mod conflict_tests;
#[cfg(test)]
mod db_tests;
#[cfg(test)]
mod group_commit_tests;
#[cfg(test)]
mod si_tests;
#[cfg(test)]
mod snapshot_tests;
#[cfg(test)]
mod txn_tests;

pub use batch::{BatchEntry, WriteBatch};
pub use db::Db;
pub use db_iter::DbIterator;
pub use options::{CompressionType, Durability, Options, RecoveryMode};
pub use repair::{RepairReport, repair, repair_with_fs};
pub use snapshot::Snapshot;
pub use stats::{LevelStats, Stats};
pub use txn::{Transaction, TxnIterator};

/// Number of levels in the tree (L0 through L6).
pub const NUM_LEVELS: usize = 7;
