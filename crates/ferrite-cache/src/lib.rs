//! A sharded, byte-bounded cache for SSTable blocks.
//!
//! * **Sharded.** Keys hash to one of several independently locked shards, so
//!   concurrent readers rarely contend on the same lock.
//! * **Two eviction policies.** [`Policy::S3Fifo`] (Yang et al., SOSP 2023)
//!   puts new entries in a small FIFO, promotes to a main FIFO only those hit
//!   again, and remembers recent evictions in a ghost queue, so one large
//!   scan cannot flush the hot set. [`Policy::Lru`] is the baseline it is
//!   measured against.
//! * **Charged by bytes,** not entries, so the capacity bounds memory
//!   regardless of block size. The bookkeeping itself is not counted.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};

mod lru;
mod s3fifo;
#[cfg(test)]
mod tests;

/// Identifies a cached block: which table file, and where in it.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, PartialOrd, Ord)]
pub struct CacheKey {
    /// The SSTable's file number (unique for the lifetime of a database).
    pub file_number: u64,
    /// Byte offset of the block within that file.
    pub block_offset: u64,
}

/// How a full cache chooses what to drop.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Policy {
    /// Least recently used.
    Lru,
    /// Small and main FIFO queues with a ghost queue.
    S3Fifo,
}

const SHARDS: usize = 16;

#[derive(Debug)]
enum Shard<V> {
    Lru(lru::Lru<V>),
    S3Fifo(s3fifo::S3Fifo<V>),
}

/// A thread-safe cache of cheaply clonable values, such as `Arc`s.
#[derive(Debug)]
pub struct Cache<V> {
    shards: Vec<Mutex<Shard<V>>>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl<V: Clone> Cache<V> {
    /// A cache holding at most `capacity` bytes of charged entries.
    pub fn new(capacity: usize, policy: Policy) -> Self {
        Self::with_shards(capacity, policy, SHARDS)
    }

    /// Like [`Cache::new`] with an explicit shard count. An entry larger than
    /// `capacity / shards` is never cached.
    pub fn with_shards(capacity: usize, policy: Policy, shards: usize) -> Self {
        let shards = shards.max(1);
        let per_shard = capacity / shards;
        Cache {
            shards: (0..shards)
                .map(|_| {
                    Mutex::new(match policy {
                        Policy::Lru => Shard::Lru(lru::Lru::new(per_shard)),
                        Policy::S3Fifo => Shard::S3Fifo(s3fifo::S3Fifo::new(per_shard)),
                    })
                })
                .collect(),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    fn shard(&self, key: CacheKey) -> MutexGuard<'_, Shard<V>> {
        // Offsets are multiples of similar sizes, so mix before reducing.
        let mixed = (key.file_number.rotate_left(32) ^ key.block_offset)
            .wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let index = (mixed >> 32) as usize % self.shards.len();
        self.shards[index].lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The cached value for `key`.
    pub fn get(&self, key: CacheKey) -> Option<V> {
        let found = match &mut *self.shard(key) {
            Shard::Lru(c) => c.get(key),
            Shard::S3Fifo(c) => c.get(key),
        };
        let counter = if found.is_some() {
            &self.hits
        } else {
            &self.misses
        };
        counter.fetch_add(1, Ordering::Relaxed);
        found
    }

    /// Offers `value`, which occupies `charge` bytes, to the cache. A key that
    /// is already present keeps its value: blocks are immutable.
    pub fn insert(&self, key: CacheKey, value: V, charge: usize) {
        match &mut *self.shard(key) {
            Shard::Lru(c) => c.insert(key, value, charge),
            Shard::S3Fifo(c) => c.insert(key, value, charge),
        }
    }

    /// Bytes currently charged.
    pub fn used_bytes(&self) -> usize {
        self.shards
            .iter()
            .map(|s| match &*s.lock().unwrap_or_else(|e| e.into_inner()) {
                Shard::Lru(c) => c.used(),
                Shard::S3Fifo(c) => c.used(),
            })
            .sum()
    }

    /// Lookups that found their key, and lookups that did not.
    pub fn hits_and_misses(&self) -> (u64, u64) {
        (
            self.hits.load(Ordering::Relaxed),
            self.misses.load(Ordering::Relaxed),
        )
    }
}
