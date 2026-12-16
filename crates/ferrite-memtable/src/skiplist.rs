//! Insert-only concurrent skiplist over arena-allocated nodes.
//!
//! # Concurrency contract
//!
//! * Any number of threads may insert at once. The arena's mutex is held
//!   only for the pointer bump that allocates a node; the node is then
//!   initialized privately and linked bottom-up with one compare-and-swap
//!   per level (see `insert_impl`). A failed CAS means another writer
//!   linked a node into the same gap: the splice for that level is
//!   recomputed from the old predecessor, which is safe because nodes are
//!   never removed.
//! * Keys must be unique. Internal keys are, through their sequence numbers;
//!   two inserts of the same key would race for the same position.
//! * Readers never lock. A node's header, key and value bytes are written
//!   completely before the node is linked in with `Release` CASes, and
//!   readers and writers follow links with `Acquire` loads, so any thread
//!   that can reach a node sees it fully initialized. Nodes are never
//!   modified (except their forward links) or removed until the whole
//!   skiplist is dropped.
//! * Linking bottom-up means a node reachable at level `l` is linked at every
//!   level below, so a search can always descend from it.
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
use std::ptr::NonNull;

use ferrite_core::key::compare_internal_keys;

use crate::MAX_HEIGHT;
use crate::arena::Arena;
use crate::sync::{AtomicPtr, AtomicU64, AtomicUsize, Mutex, Ordering as AtomicOrdering};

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

/// Bytes needed for a node with the given tower height and payload.
fn node_size(height: usize, key_len: usize, value_len: usize) -> usize {
    HEAD_SIZE + height * LINK_SIZE + key_len + value_len
}

/// Writes a node (header, null tower, key `key_prefix ‖ key_suffix`, value)
/// into `mem` and returns it.
///
/// # Safety
/// `mem` must point to `node_size(height, key_len, value_len)` writable,
/// 8-aligned bytes from the skiplist's arena that no other thread can see.
unsafe fn init_node(
    mem: NonNull<u8>,
    height: usize,
    key_prefix: &[u8],
    key_suffix: &[u8],
    value: &[u8],
) -> Link {
    let key_len = key_prefix.len() + key_suffix.len();
    let key_len32 = u32::try_from(key_len).expect("key longer than 4 GiB");
    let value_len32 = u32::try_from(value.len()).expect("value longer than 4 GiB");
    let node = mem.cast::<NodeHead>().as_ptr();
    // SAFETY: the caller guarantees `node` points to enough fresh, 8-aligned,
    // writable bytes that no other thread can see yet.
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

/// Debug check that `next` (the successor found for `key` at level 0) does
/// not hold the same key.
#[inline]
fn debug_assert_unique(next: Link, key: &[u8]) {
    if cfg!(debug_assertions) && !next.is_null() {
        // SAFETY: non-null links point to published nodes.
        let same = compare_internal_keys(unsafe { node::key(next) }, key) == Ordering::Equal;
        debug_assert!(!same, "duplicate internal key");
    }
}

/// Skiplist keyed by encoded internal keys (see `ferrite_core::key`).
pub struct SkipList {
    head: Link,
    max_height: AtomicUsize,
    /// Node memory. Locked only for the pointer bump in [`Arena::alloc`];
    /// nodes are initialized and linked outside the lock.
    arena: Mutex<Arena>,
    /// Counter feeding [`SkipList::random_height`].
    rng: AtomicU64,
    len: AtomicUsize,
    memory: AtomicUsize,
}

// SAFETY: nodes live in the arena owned by the skiplist and are only freed
// when the SkipList drops. Shared access follows the contract in the module
// docs: node contents are immutable once published, links are atomics, and
// the arena's bookkeeping is behind a mutex, so sharing references across
// threads is sound.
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
        let mem = arena.alloc(node_size(MAX_HEIGHT, 0, 0));
        // SAFETY: the arena just handed out a fresh block of the right size
        // and nothing else can see it.
        let head = unsafe { init_node(mem, MAX_HEIGHT, &[], &[], &[]) };
        let memory = AtomicUsize::new(arena.used_bytes());
        SkipList {
            head,
            max_height: AtomicUsize::new(1),
            arena: Mutex::new(arena),
            rng: AtomicU64::new(0),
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
    /// `key_prefix ‖ key_suffix`. The arena lock covers only the allocation.
    fn alloc_node(
        &self,
        height: usize,
        key_prefix: &[u8],
        key_suffix: &[u8],
        value: &[u8],
    ) -> Link {
        let size = node_size(height, key_prefix.len() + key_suffix.len(), value.len());
        let (mem, used) = {
            let mut arena = self.arena.lock().unwrap_or_else(|e| e.into_inner());
            let mem = arena.alloc(size);
            (mem, arena.used_bytes())
        };
        // `used` grows with every allocation; concurrent writers may report
        // out of order, so keep the largest.
        self.memory.fetch_max(used, AtomicOrdering::Relaxed);
        // SAFETY: the arena handed out `size` fresh bytes, disjoint from every
        // other allocation, and the node is unreachable until linked.
        unsafe { init_node(mem, height, key_prefix, key_suffix, value) }
    }

    /// A random tower height with branching factor 4. splitmix64 over a
    /// shared counter: every call takes a distinct counter value without a
    /// lock, and the mix spreads it over 64 bits, two of which decide each
    /// extra level.
    fn random_height(&self) -> usize {
        const GAMMA: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut z = self
            .rng
            .fetch_add(GAMMA, AtomicOrdering::Relaxed)
            .wrapping_add(GAMMA);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        let mut height = 1;
        while height < MAX_HEIGHT && z & 3 == 0 {
            height += 1;
            z >>= 2;
        }
        height
    }

    /// Walks right from `before` at `level` and returns `(prev, next)` with
    /// `key(prev) < key <= key(next)`; a null `next` is the end of the list.
    ///
    /// `before` must be the head, or a node with key < `key` that is linked
    /// at `level` (so its height is greater than `level`).
    fn find_splice_for_level(&self, key: &[u8], level: usize, mut before: Link) -> (Link, Link) {
        loop {
            // SAFETY: `before` is the head (height MAX_HEIGHT) or a published
            // node linked at `level`, which therefore has height > level.
            let after = unsafe { node::next(before, level) };
            // SAFETY: non-null links point to published nodes.
            let advance = !after.is_null()
                && compare_internal_keys(unsafe { node::key(after) }, key) == Ordering::Less;
            if !advance {
                return (before, after);
            }
            // `after` was reached through a level-`level` link.
            before = after;
        }
    }

    /// Returns the first node with key >= `key`, or null.
    fn find_greater_or_equal(&self, key: &[u8]) -> Link {
        // A stale height only costs speed: every node is linked at level 0
        // before any higher level, and levels the head has not been linked
        // at yet hold null.
        let top = self.max_height.load(AtomicOrdering::Relaxed);
        let mut before = self.head;
        let mut after = ptr::null_mut();
        for level in (0..top).rev() {
            (before, after) = self.find_splice_for_level(key, level, before);
        }
        after
    }

    /// Inserts `key_prefix ‖ key_suffix` → `value`. Safe to call from several
    /// threads at once. Keys must be unique (internal keys are, through
    /// their sequence numbers); inserting a key twice is a logic error that
    /// debug builds catch with an assertion.
    pub fn insert(&self, key_prefix: &[u8], key_suffix: &[u8], value: &[u8]) {
        self.insert_impl(key_prefix, key_suffix, value, None, AtomicOrdering::Release);
    }

    /// Insert with a chosen tower height and link ordering, so loom tests
    /// can control the shape of the list and run a negative control.
    #[cfg(all(test, loom))]
    pub(crate) fn insert_for_loom(
        &self,
        key: &[u8],
        value: &[u8],
        height: usize,
        publish: AtomicOrdering,
    ) {
        self.insert_impl(key, &[], value, Some(height), publish);
    }

    /// Lock-free linking (the arena lock is held only inside `alloc_node`).
    ///
    /// 1. Allocate and fully initialize the node.
    /// 2. Raise `max_height` with `fetch_max` and find the splice
    ///    (`prev[l] < key <= next[l]`) at every level from the top down.
    /// 3. Link bottom-up. At each level store `node.next[l] = next[l]`, then
    ///    CAS `prev[l].next[l]` from `next[l]` to `node`. If the CAS fails
    ///    another writer linked a node between `prev[l]` and `next[l]`;
    ///    recompute that level's splice starting from `prev[l]` (still
    ///    before `key`, and never unlinked) and retry.
    ///
    /// Linking bottom-up keeps the invariant readers and writers rely on: a
    /// node reachable at level `l` is already linked at every level below.
    fn insert_impl(
        &self,
        key_prefix: &[u8],
        key_suffix: &[u8],
        value: &[u8],
        height: Option<usize>,
        publish: AtomicOrdering,
    ) {
        let height = height
            .unwrap_or_else(|| self.random_height())
            .clamp(1, MAX_HEIGHT);
        let node = self.alloc_node(height, key_prefix, key_suffix, value);
        // SAFETY: `node` is initialized; nobody else can see it yet.
        let key = unsafe { node::key(node) };

        // Readers that see the larger height before the node is linked find
        // null links from the head at the new levels, which is harmless.
        let top = self
            .max_height
            .fetch_max(height, AtomicOrdering::Relaxed)
            .max(height);
        let mut prev = [self.head; MAX_HEIGHT];
        let mut next = [ptr::null_mut(); MAX_HEIGHT];
        let mut before = self.head;
        for level in (0..top).rev() {
            (prev[level], next[level]) = self.find_splice_for_level(key, level, before);
            before = prev[level];
        }
        debug_assert_unique(next[0], key);

        for level in 0..height {
            loop {
                // SAFETY: `node` has height > level and is not yet reachable
                // at this level, so this thread alone writes its slot; the
                // CAS below publishes the store. `prev[level]` is the head or
                // a published node linked at `level`.
                let linked = unsafe {
                    node::tower(node, level).store(next[level], AtomicOrdering::Relaxed);
                    node::tower(prev[level], level).compare_exchange(
                        next[level],
                        node,
                        publish,
                        // The observed value is discarded: the splice is
                        // recomputed with Acquire loads.
                        AtomicOrdering::Relaxed,
                    )
                };
                if linked.is_ok() {
                    break;
                }
                (prev[level], next[level]) = self.find_splice_for_level(key, level, prev[level]);
                if level == 0 {
                    debug_assert_unique(next[0], key);
                }
            }
        }
        self.len.fetch_add(1, AtomicOrdering::Relaxed);
    }

    /// The keys linked at `level`, in list order (tests only).
    #[cfg(test)]
    pub(crate) fn keys_at_level(&self, level: usize) -> Vec<Vec<u8>> {
        let mut keys = Vec::new();
        // SAFETY: the head has height MAX_HEIGHT > level; every node reached
        // through a level-`level` link is published and has height > level.
        unsafe {
            let mut x = node::next(self.head, level);
            while !x.is_null() {
                keys.push(node::key(x).to_vec());
                x = node::next(x, level);
            }
        }
        keys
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
        Position(self.find_greater_or_equal(target))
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
