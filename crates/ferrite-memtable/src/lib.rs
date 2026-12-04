//! In-memory write buffer.
//!
//! # Design (planned for Phase 1, made concurrent in Phase 3)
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
//!   Inserts link nodes level by level with compare-and-swap, so several
//!   writers can insert at once (the write path decides whether to use that).
//! * **Size accounting.** The arena reports bytes used; the engine freezes
//!   the memtable and schedules a flush when it crosses `write_buffer_size`.
//!
//! This crate will contain the only non-trivial `unsafe` in the engine. It is
//! tested under Miri and with `loom` model checking in CI.

/// Default memtable capacity before it is frozen and flushed (64 MiB).
pub const DEFAULT_WRITE_BUFFER_SIZE: usize = 64 * 1024 * 1024;

/// Maximum skiplist height. With branching factor 4, 12 levels index about
/// 4^12 = 16M entries before towers saturate.
pub const MAX_HEIGHT: usize = 12;
