//! In-memory write buffer.
//!
//! # Design
//!
//! The memtable is an insert-only skiplist keyed by encoded internal keys
//! (`ferrite_core::key`). Deletes are inserts of tombstones and updates are
//! inserts with a higher sequence number, so nodes are never unlinked.
//!
//! * **Arena allocation.** Nodes, keys and values are bump-allocated in large
//!   chunks owned by the memtable. Allocation is a pointer increment, there
//!   is no per-node `Box`, and the whole arena is freed in one go after flush.
//! * **No memory reclamation scheme needed.** Since nodes are never removed
//!   while the memtable lives, readers need no epochs or hazard pointers:
//!   the `Arc` holding the memtable keeps every node alive.
//! * **Concurrency.** Readers traverse with `Acquire` loads and never block.
//!   Several writers can insert at once: a mutex guards only the arena's
//!   pointer bump, and nodes are linked bottom-up with one compare-and-swap
//!   per level. Keys must be unique, which internal keys guarantee through
//!   their sequence numbers.
//! * **Size accounting.** The arena reports bytes used; the engine freezes
//!   the memtable and schedules a flush when it crosses `write_buffer_size`.
//!
//! Apart from the calls to hardware CRC32C in `ferrite-core`'s `checksum.rs`,
//! this crate contains the only `unsafe` in the engine, confined to `arena.rs`
//! and `skiplist.rs`. It is tested under Miri in CI and model checked with
//! `loom` (`RUSTFLAGS="--cfg loom"`, see `docs/TESTING.md`).

mod arena;
mod memtable;
mod skiplist;
mod sync;

pub use memtable::{Lookup, MemTable, MemTableIter};
pub use skiplist::{Cursor, Position, SkipList};

#[cfg(test)]
mod tests;

#[cfg(all(test, loom))]
mod loom_tests;

/// Default memtable capacity before it is frozen and flushed (64 MiB).
pub const DEFAULT_WRITE_BUFFER_SIZE: usize = 64 * 1024 * 1024;

/// Maximum skiplist height. With branching factor 4, 12 levels index about
/// 4^12 = 16M entries before towers saturate.
#[cfg(not(loom))]
pub const MAX_HEIGHT: usize = 12;

/// Under loom a small height keeps the state space tractable.
#[cfg(loom)]
pub const MAX_HEIGHT: usize = 4;
