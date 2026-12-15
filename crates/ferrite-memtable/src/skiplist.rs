//! Insert-only concurrent skiplist over arena-allocated nodes.
//!
//! # Concurrency contract
//!
//! * Inserts are serialized by an internal mutex (Phase 1: one writer at a
//!   time). Lock-free multi-writer inserts are a Phase 3 change.
//! * Readers never lock. A node's header, key and value bytes are written
//!   completely before the node is linked in with `Release` stores, and
//!   readers follow links with `Acquire` loads, so a reader that can reach a
//!   node sees it fully initialized. Nodes are never modified (except their
//!   forward links) or removed until the whole skiplist is dropped.
//!
//! # Node layout (8-byte aligned, inside the arena)
//!
//! ```text
//! +---------+-----------+--------+-----------------------+-----+-------+
//! | key_len | value_len | height | tower[height]:AtomicPtr| key | value |
//! |  u32    |   u32     |  u64   |   8 bytes each          |     |       |
//! +---------+-----------+--------+-----------------------+-----+-------+
//! ```

use std::cmp::Ordering;
use std::mem::size_of;
use std::ptr;

use ferrite_core::key::compare_internal_keys;

use crate::MAX_HEIGHT;
use crate::arena::Arena;
use crate::sync::{AtomicPtr, AtomicUsize, Mutex, Ordering as AtomicOrdering};

#[repr(C)]
struct NodeHead {
    key_len: u32,
    value_len: u32,
    height: u64,
    /// Model-checking marker (loom builds only). loom cannot see plain arena
    /// bytes, so the initializing write and every read of the node's
    /// header, key or value are recorded here. If a reader can reach a node
    /// without a happens-before edge from its initialization (a missing
    /// Release/Acquire pair at publication), loom reports a causality
    /// violation.
    #[cfg(loom)]
    init: loom::cell::UnsafeCell<()>,
}

const HEAD_SIZE: usize = size_of::<NodeHead>();
const LINK_SIZE: usize = size_of::<AtomicPtr<NodeHead>>();

/// A pointer to a node; null means "end of list".
type Link = *mut NodeHead;

/// Accessors over raw node memory.
///
/// All functions require `node` to point to a node created by
/// [`SkipList::alloc_node`] whose skiplist is still alive.
mod node {
    use super::*;

    /// Records a read of the node's initialized contents for loom.
    #[cfg(loom)]
    unsafe fn check_init(node: Link) {
        // SAFETY: caller guarantees a live node; `init` is written once in
        // `alloc_node` and only read afterwards.
        unsafe { (*node).init.with(|_| ()) }
    }

    pub(super) unsafe fn height(node: Link) -> usize {
        // SAFETY: caller guarantees a live, initialized node.
        unsafe {
            #[cfg(loom)]
            check_init(node);
            (*node).height as usize
        }
    }

    pub(super) unsafe fn tower<'a>(node: Link, level: usize) -> &'a AtomicPtr<NodeHead> {
        // SAFETY: caller guarantees a live node with `level < height`; the
        // tower slot lies inside the node's allocation and was initialized
        // as an AtomicPtr before the node became reachable.
        unsafe {
            debug_assert!(level < height(node));
            &*(node
                .cast::<u8>()
                .add(HEAD_SIZE + level * LINK_SIZE)
                .cast::<AtomicPtr<NodeHead>>())
        }
    }

    pub(super) unsafe fn key<'a>(node: Link) -> &'a [u8] {
        // SAFETY: caller guarantees a live node; key bytes were written before
        // publication and are never modified afterwards.
        unsafe {
            #[cfg(loom)]
            check_init(node);
            let off = HEAD_SIZE + height(node) * LINK_SIZE;
            std::slice::from_raw_parts(node.cast::<u8>().add(off), (*node).key_len as usize)
        }
    }

    pub(super) unsafe fn value<'a>(node: Link) -> &'a [u8] {
        // SAFETY: as for `key`.
        unsafe {
            #[cfg(loom)]
            check_init(node);
            let off = HEAD_SIZE + height(node) * LINK_SIZE + (*node).key_len as usize;
            std::slice::from_raw_parts(node.cast::<u8>().add(off), (*node).value_len as usize)
        }
    }

    pub(super) unsafe fn next(node: Link, level: usize) -> Link {
        // SAFETY: forwarded to `tower`.
        unsafe { tower(node, level).load(AtomicOrdering::Acquire) }
    }
}

struct Writer {
    arena: Arena,
    rng: u64,
}

/// Skiplist keyed by encoded internal keys (see `ferrite_core::key`).
pub struct SkipList {
    head: Link,
    max_height: AtomicUsize,
    writer: Mutex<Writer>,
    len: AtomicUsize,
    memory: AtomicUsize,
}

// SAFETY: nodes live in the arena owned by `writer` and are only freed when
// the SkipList drops. Shared access follows the contract in the module docs:
// node contents are immutable once published and links are atomics, so
// sharing references across threads is sound.
unsafe impl Send for SkipList {}
// SAFETY: see above.
unsafe impl Sync for SkipList {}

impl std::fmt::Debug for SkipList {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SkipList")
            .field("len", &self.len())
            .field("memory", &self.memory_usage())
            .finish()
    }
}

impl Default for SkipList {
    fn default() -> Self {
        Self::new()
    }
}

impl SkipList {
    /// Creates an empty skiplist.
    pub fn new() -> Self {
        let mut arena = Arena::new();
        let head = Self::alloc_node(&mut arena, MAX_HEIGHT, &[], &[], &[]);
        let memory = AtomicUsize::new(arena.used_bytes());
        SkipList {
            head,
            max_height: AtomicUsize::new(1),
            writer: Mutex::new(Writer {
                arena,
                rng: 0x2545_f491_4f6c_dd1d,
            }),
            len: AtomicUsize::new(0),
            memory,
        }
    }

    /// Number of entries.
    pub fn len(&self) -> usize {
        self.len.load(AtomicOrdering::Relaxed)
    }

    /// Whether the list is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Bytes of arena space used by nodes (keys, values, towers, headers).
    pub fn memory_usage(&self) -> usize {
        self.memory.load(AtomicOrdering::Relaxed)
    }

    /// Allocates and initializes an unlinked node whose key is
    /// `key_prefix ‖ key_suffix`.
    fn alloc_node(
        arena: &mut Arena,
        height: usize,
        key_prefix: &[u8],
        key_suffix: &[u8],
        value: &[u8],
    ) -> Link {
        let key_len = key_prefix.len() + key_suffix.len();
        let key_len32 = u32::try_from(key_len).expect("key longer than 4 GiB");
        let value_len32 = u32::try_from(value.len()).expect("value longer than 4 GiB");
        let size = HEAD_SIZE + height * LINK_SIZE + key_len + value.len();
        let node = arena.alloc(size).cast::<NodeHead>().as_ptr();
        // SAFETY: `node` points to `size` fresh, 8-aligned, writable bytes
        // that no other thread can see yet.
        unsafe {
            node.write(NodeHead {
                key_len: key_len32,
                value_len: value_len32,
                height: height as u64,
                #[cfg(loom)]
                init: loom::cell::UnsafeCell::new(()),
            });
            // Record the initializing write for loom (no-op otherwise).
            #[cfg(loom)]
            (*node).init.with_mut(|_| ());
            let tower = node
                .cast::<u8>()
                .add(HEAD_SIZE)
                .cast::<AtomicPtr<NodeHead>>();
            for level in 0..height {
                tower.add(level).write(AtomicPtr::new(ptr::null_mut()));
            }
            let key_ptr = node.cast::<u8>().add(HEAD_SIZE + height * LINK_SIZE);
            ptr::copy_nonoverlapping(key_prefix.as_ptr(), key_ptr, key_prefix.len());
            ptr::copy_nonoverlapping(
                key_suffix.as_ptr(),
                key_ptr.add(key_prefix.len()),
                key_suffix.len(),
            );
            ptr::copy_nonoverlapping(value.as_ptr(), key_ptr.add(key_len), value.len());
        }
        node
    }

    fn random_height(rng: &mut u64) -> usize {
        // xorshift64*, branching factor 4.
        let mut height = 1;
        loop {
            *rng ^= *rng >> 12;
            *rng ^= *rng << 25;
            *rng ^= *rng >> 27;
            let r = rng.wrapping_mul(0x2545_f491_4f6c_dd1d);
            if height < MAX_HEIGHT && r.is_multiple_of(4) {
                height += 1;
            } else {
                return height;
            }
        }
    }

    /// Returns the first node with key >= `key`, filling `prev[level]` with
    /// the last node before it at each level when `prev` is given.
    fn find_greater_or_equal(&self, key: &[u8], mut prev: Option<&mut [Link; MAX_HEIGHT]>) -> Link {
        let mut x = self.head;
        let mut level = self.max_height.load(AtomicOrdering::Relaxed) - 1;
        loop {
            // SAFETY: `x` is the head or a node reached through links, so it
            // is live; `level < max_height <= height(x)` holds for the head
            // and for every node we advance to at this level.
            let next = unsafe { node::next(x, level) };
            // SAFETY: non-null links point to published nodes.
            let advance = !next.is_null()
                && compare_internal_keys(unsafe { node::key(next) }, key) == Ordering::Less;
            if advance {
                x = next;
            } else {
                if let Some(p) = prev.as_deref_mut() {
                    p[level] = x;
                }
                if level == 0 {
                    return next;
                }
                level -= 1;
            }
        }
    }

    /// Inserts `key_prefix ‖ key_suffix` → `value`. Keys must be unique
    /// (internal keys are, through their sequence numbers).
    pub fn insert(&self, key_prefix: &[u8], key_suffix: &[u8], value: &[u8]) {
        self.insert_impl(key_prefix, key_suffix, value, None, AtomicOrdering::Release);
    }

    /// Insert with a chosen tower height and publication ordering, so loom
    /// tests can control the shape of the list and run a negative control.
    #[cfg(loom)]
    pub(crate) fn insert_for_loom(
        &self,
        key: &[u8],
        value: &[u8],
        height: usize,
        publish: AtomicOrdering,
    ) {
        self.insert_impl(key, &[], value, Some(height), publish);
    }

    fn insert_impl(
        &self,
        key_prefix: &[u8],
        key_suffix: &[u8],
        value: &[u8],
        height: Option<usize>,
        publish: AtomicOrdering,
    ) {
        let mut w = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        let random = Self::random_height(&mut w.rng);
        let height = height.unwrap_or(random).clamp(1, MAX_HEIGHT);
        let node = Self::alloc_node(&mut w.arena, height, key_prefix, key_suffix, value);
        self.memory
            .store(w.arena.used_bytes(), AtomicOrdering::Relaxed);

        let mut prev = [self.head; MAX_HEIGHT];
        // SAFETY: `node` is initialized; nobody else can see it yet.
        let key = unsafe { node::key(node) };
        let _found = self.find_greater_or_equal(key, Some(&mut prev));
        #[cfg(debug_assertions)]
        {
            // SAFETY: non-null links point to published nodes.
            let dup = !_found.is_null()
                && compare_internal_keys(unsafe { node::key(_found) }, key) == Ordering::Equal;
            debug_assert!(!dup, "duplicate internal key");
        }

        let max = self.max_height.load(AtomicOrdering::Relaxed);
        if height > max {
            // `prev` already holds the head for the new levels. Readers that
            // see the larger height early just find null links from the head.
            self.max_height.store(height, AtomicOrdering::Relaxed);
        }
        for (level, p) in prev.iter().enumerate().take(height) {
            // SAFETY: `p` is the head or a published node with height > level;
            // `node` has height `height` > level. The Release store publishes
            // the node's fully initialized contents to readers. Holding the
            // writer lock means no concurrent insert changes these links.
            unsafe {
                let succ = node::tower(*p, level).load(AtomicOrdering::Relaxed);
                node::tower(node, level).store(succ, AtomicOrdering::Relaxed);
                node::tower(*p, level).store(node, publish);
            }
        }
        self.len.fetch_add(1, AtomicOrdering::Relaxed);
    }

    /// A cursor positioned nowhere; see [`Cursor`].
    pub fn cursor(&self) -> Cursor<'_> {
        Cursor {
            list: self,
            pos: Position::END,
        }
    }

    /// Position of the first entry.
    pub fn first(&self) -> Position {
        // SAFETY: the head is live for the skiplist's lifetime.
        Position(unsafe { node::next(self.head, 0) })
    }

    /// Position of the first entry with key >= `target`.
    pub fn seek(&self, target: &[u8]) -> Position {
        Position(self.find_greater_or_equal(target, None))
    }

    /// Position after `pos`.
    ///
    /// # Safety
    /// `pos` must be a valid position produced by this skiplist.
    pub unsafe fn next(&self, pos: Position) -> Position {
        assert!(pos.is_valid(), "next() past the end");
        // SAFETY: caller guarantees `pos` is a published node of this list.
        Position(unsafe { node::next(pos.0, 0) })
    }

    /// Key and value at `pos`.
    ///
    /// # Safety
    /// `pos` must be a valid position produced by this skiplist.
    pub unsafe fn entry(&self, pos: Position) -> (&[u8], &[u8]) {
        assert!(pos.is_valid(), "entry() at the end");
        // SAFETY: caller guarantees `pos` is a published node of this list,
        // which lives as long as `&self`.
        unsafe { (node::key(pos.0), node::value(pos.0)) }
    }
}

/// An entry position not tied to a borrow, for iterators that own the
/// skiplist through an `Arc`. Only meaningful for the list that produced it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Position(Link);

impl Position {
    /// The past-the-end position.
    pub const END: Position = Position(ptr::null_mut());

    /// Whether this refers to an entry.
    pub fn is_valid(self) -> bool {
        !self.0.is_null()
    }
}

/// A position in the skiplist, borrowing it. Safe wrapper over [`Position`].
#[derive(Clone, Copy)]
pub struct Cursor<'a> {
    list: &'a SkipList,
    pos: Position,
}

impl std::fmt::Debug for Cursor<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cursor")
            .field("valid", &self.valid())
            .finish()
    }
}

impl<'a> Cursor<'a> {
    /// Whether the cursor is on an entry.
    pub fn valid(&self) -> bool {
        self.pos.is_valid()
    }

    /// Moves to the first entry.
    pub fn seek_to_first(&mut self) {
        self.pos = self.list.first();
    }

    /// Moves to the first entry with key >= `target`.
    pub fn seek(&mut self, target: &[u8]) {
        self.pos = self.list.seek(target);
    }

    /// Moves to the next entry. Requires `valid()`.
    pub fn next(&mut self) {
        // SAFETY: `pos` was produced by `self.list`.
        self.pos = unsafe { self.list.next(self.pos) };
    }

    /// The current key. Requires `valid()`.
    pub fn key(&self) -> &'a [u8] {
        // SAFETY: `pos` was produced by `self.list`, borrowed for 'a.
        unsafe { self.list.entry(self.pos).0 }
    }

    /// The current value. Requires `valid()`.
    pub fn value(&self) -> &'a [u8] {
        // SAFETY: as for `key`.
        unsafe { self.list.entry(self.pos).1 }
    }
}
