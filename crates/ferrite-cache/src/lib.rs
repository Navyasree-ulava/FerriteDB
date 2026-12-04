//! Block cache for decompressed SSTable blocks.
//!
//! # Design (planned for Phase 2)
//!
//! * **Sharded.** Keys hash to one of N independently locked shards, so
//!   concurrent readers rarely contend on the same lock.
//! * **S3-FIFO eviction** (Yang et al., SOSP 2023). New entries go to a
//!   small FIFO; only entries hit again while there are promoted to the main
//!   FIFO, and a ghost queue remembers recent evictions. Compared with LRU it
//!   resists scans (one big range scan cannot flush the hot set) and a hit
//!   only sets a bit instead of moving a list node, which matters under
//!   concurrency. It will be benchmarked against plain LRU before adoption.
//! * **Charged by bytes,** not entries, so the configured capacity bounds
//!   memory regardless of block size.

/// Identifies a cached block: which table file, and where in it.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, PartialOrd, Ord)]
pub struct CacheKey {
    /// The SSTable's file number (unique for the lifetime of a database).
    pub file_number: u64,
    /// Byte offset of the block within that file.
    pub block_offset: u64,
}

/// Default block cache capacity (64 MiB).
pub const DEFAULT_CAPACITY_BYTES: usize = 64 * 1024 * 1024;
