//! The LSM-tree: ties the WAL, memtables and SSTables into a database.
//!
//! # Responsibilities (planned, by phase)
//!
//! * **Phase 1:** directory layout ([`filename`]), MANIFEST (a log of
//!   `VersionEdit`s describing which SSTables exist at which level), the
//!   `CURRENT` pointer, memtable flush to L0, and recovery: read `CURRENT`,
//!   replay the MANIFEST, then replay WAL files newer than the last flush.
//! * **Phase 2:** leveled compaction, tombstone garbage collection, merging
//!   iterators across memtables and levels, write-amplification accounting.
//! * **Phase 3:** a `SuperVersion` (memtable + immutable memtables + current
//!   version) published with an atomic pointer swap so reads never take the
//!   write lock; background flush/compaction threads; write stalls.
//! * **Phase 4:** snapshots that pin a sequence number and keep the versions
//!   they can see alive through compaction.

pub mod filename;

/// Number of levels in the tree (L0 through L6).
pub const NUM_LEVELS: usize = 7;
