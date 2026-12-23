//! The read side of the database: the current [`SuperVersion`] and the
//! visible sequence number, published without a lock.
//!
//! # The protocol
//!
//! [`Published`] holds two things that writers update separately: the current
//! `SuperVersion` (an atomically swapped `Arc`) and the visible sequence
//! number (an `AtomicU64`). A reader loads the **SuperVersion first and the
//! sequence number second**, and reads the SuperVersion as of that number.
//! Writers keep one invariant: when a SuperVersion is installed, every entry
//! in its immutable parts (immutable memtables and table files) has a
//! sequence number at or below the visible one. Entries in the mutable
//! memtable may be newer; readers skip them by sequence number.
//!
//! Why this order is enough: the install of the loaded SuperVersion `S`
//! happens before the load (the swap is a release, the load an acquire), and
//! the visible number was stored before that install, so the number `s` the
//! reader loads next is at least as new as anything `S`'s tables hold. Writes
//! at or below `s` that are not in `S` went into a memtable created after
//! `S` was replaced, so they are newer than everything in `S`, and the reader
//! answers as of the moment `S` was replaced, a state that existed during the
//! read. A memtable write at or below `s` that *is* in `S` is visible,
//! because the memtable insert happens before the release store of the number.
//!
//! The reverse order is wrong. Compaction discards versions that no read at
//! or after the then-visible number can see, so a reader that loads an old number and then a SuperVersion
//! installed by a later compaction can find that the version it needs was
//! discarded while the newer one is invisible to it: the key seems absent.
//! The loom models below check both orders.
//!
//! Reads at a snapshot do use the reverse order: they fix the number when
//! the snapshot is taken and load a SuperVersion at each read. That is safe
//! only because the number is registered in the snapshot list, under the
//! same lock as it is loaded, so no compaction discards what it can see; see
//! [`crate::snapshot`], which has its own loom models.
//!
//! # Guards and file deletion
//!
//! [`Published::load`] returns an `arc_swap::Guard`, which usually keeps the
//! SuperVersion alive *without* raising its strong count. Obsolete-file
//! deletion (`VersionSet::live_files`) decides which versions readers still
//! hold by `Weak::upgrade`, so a guard would be unsafe if a SuperVersion
//! could reach a zero strong count while one is held. It cannot: while the
//! SuperVersion is current, the `ArcSwap` itself holds a strong count, and
//! `ArcSwap::store` pays every outstanding guard's debt (adds a strong count
//! on the guard's behalf) before it returns. Writers only compute live files
//! after `store` returns, so a version read through a guard is always seen as
//! live. `Db::get` therefore uses `load`; scans, which outlive the call, use
//! [`Published::load_full`]. The test
//! `a_guarded_read_keeps_its_files_through_compaction` checks this.
//!
//! The same argument covers blob files. A read follows a value pointer only
//! from a table of the version it holds, and `live_files` counts every blob
//! file in a reachable version's `blob_files`. Pointers never escape that
//! set: a table's `blob_refs` lists every blob file its pointers name (flush
//! writes one blob file and lists it; compaction lists the file of every
//! pointer it copies; trivial moves and MANIFEST snapshots copy the list),
//! and `Version::apply` refuses a table whose refs are not in `blob_files`
//! and the deletion of a blob file that a table still references. A blob
//! file that loses its last reference leaves the *current* version in that
//! same edit, but stays in the older versions readers hold, so it is deleted
//! only after the last of them is gone. For the same reason `BlobCache` can
//! never re-open a file after cleanup has evicted it: no reader can still
//! name it. `blob_tests::readers_keep_blob_files_through_compaction` checks
//! this with an iterator.
//!
//! # Model checking
//!
//! Under `cfg(loom)` the `ArcSwap` is replaced by a `loom` `RwLock<Arc<_>>`
//! and the atomic by `loom`'s, so the same protocol code runs in the models.
//! The engine types are too large to model, so the models use a toy
//! SuperVersion with one key; only [`Published`] is shared with the engine.

use std::fmt;
use std::sync::Arc;

use ferrite_memtable::MemTable;

use crate::version_set::Version;

#[cfg(not(loom))]
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(loom)]
use loom::sync::atomic::{AtomicU64, Ordering};

/// What a reader needs: an immutable snapshot of the data sources.
#[derive(Debug)]
pub(crate) struct SuperVersion {
    /// The memtable that takes writes.
    pub(crate) mem: Arc<MemTable>,
    /// Frozen memtables waiting to be flushed, newest first.
    pub(crate) imms: Vec<Arc<MemTable>>,
    /// The table files.
    pub(crate) version: Arc<Version>,
}

#[cfg(not(loom))]
type Cell<T> = arc_swap::ArcSwap<T>;

/// A borrowed SuperVersion; dereferences to `Arc<T>`.
#[cfg(not(loom))]
pub(crate) type Guard<T> = arc_swap::Guard<Arc<T>>;

/// Stand-in for `ArcSwap` that loom can model.
#[cfg(loom)]
struct Cell<T>(loom::sync::RwLock<Arc<T>>);

#[cfg(loom)]
impl<T> Cell<T> {
    fn new(value: Arc<T>) -> Self {
        Cell(loom::sync::RwLock::new(value))
    }
    fn load(&self) -> Guard<T> {
        Guard(self.load_full())
    }
    fn load_full(&self) -> Arc<T> {
        Arc::clone(&self.0.read().unwrap())
    }
    fn store(&self, value: Arc<T>) {
        *self.0.write().unwrap() = value;
    }
}

/// Stand-in for `arc_swap::Guard` under loom.
#[cfg(loom)]
pub(crate) struct Guard<T>(Arc<T>);

#[cfg(loom)]
impl<T> std::ops::Deref for Guard<T> {
    type Target = Arc<T>;
    fn deref(&self) -> &Arc<T> {
        &self.0
    }
}

/// The current SuperVersion and visible sequence number; see the module docs
/// for the order in which they must be read.
pub(crate) struct Published<T> {
    current: Cell<T>,
    visible_seq: AtomicU64,
}

impl<T> Published<T> {
    pub(crate) fn new(current: Arc<T>, visible_seq: u64) -> Self {
        Published {
            current: Cell::new(current),
            visible_seq: AtomicU64::new(visible_seq),
        }
    }

    /// The SuperVersion and the sequence number to read it at, without
    /// touching the SuperVersion's reference count in the common case.
    /// Hold the guard only for a short read.
    pub(crate) fn load(&self) -> (Guard<T>, u64) {
        // Order matters: SuperVersion first, then the sequence number.
        let current = self.current.load();
        let seq = self.visible_seq.load(Ordering::Acquire);
        (current, seq)
    }

    /// Like [`load`](Self::load), but returns an owned `Arc` that may be
    /// kept for as long as needed.
    pub(crate) fn load_full(&self) -> (Arc<T>, u64) {
        // Order matters: SuperVersion first, then the sequence number.
        let current = self.current.load_full();
        let seq = self.visible_seq.load(Ordering::Acquire);
        (current, seq)
    }

    /// The SuperVersion alone, for a read at a registered snapshot, whose
    /// sequence number was fixed *before* this load (see
    /// [`crate::snapshot`]). Without a registration that order is wrong: see
    /// the module docs.
    pub(crate) fn current(&self) -> Guard<T> {
        self.current.load()
    }

    /// Like [`current`](Self::current), but returns an owned `Arc`.
    pub(crate) fn current_full(&self) -> Arc<T> {
        self.current.load_full()
    }

    /// Makes writes up to `seq` visible. Call after they are in the
    /// memtable of the current SuperVersion.
    pub(crate) fn publish_seq(&self, seq: u64) {
        self.visible_seq.store(seq, Ordering::Release);
    }

    /// The visible sequence number, without a SuperVersion (for recording
    /// in the MANIFEST, not for reads).
    pub(crate) fn visible_seq(&self) -> u64 {
        self.visible_seq.load(Ordering::Acquire)
    }

    /// Installs a new SuperVersion. Its immutable parts must hold no entry
    /// newer than the visible sequence number.
    pub(crate) fn install(&self, current: Arc<T>) {
        self.current.store(current);
    }
}

impl<T> fmt::Debug for Published<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Published")
            .field("visible_seq", &self.visible_seq.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// Model checks of the load order. Run with `RUSTFLAGS="--cfg loom"`; see
/// `docs/TESTING.md`.
#[cfg(all(test, loom))]
mod loom_tests {
    use loom::sync::Mutex;
    use loom::thread;

    use super::*;

    /// A memtable holding at most one entry of the single key: 0 when empty,
    /// otherwise the entry's sequence number (which is also its value).
    #[derive(Debug)]
    struct Mem(AtomicU64);

    /// A one-key SuperVersion: the active memtable and the table versions,
    /// newest first.
    #[derive(Debug)]
    struct Toy {
        mem: Arc<Mem>,
        tables: Vec<u64>,
    }

    impl Toy {
        fn get(&self, snapshot: u64) -> Option<u64> {
            let m = self.mem.0.load(Ordering::Acquire);
            if m != 0 && m <= snapshot {
                return Some(m);
            }
            self.tables.iter().copied().find(|&s| s <= snapshot)
        }
    }

    /// The value of the key once `seq` is visible: version 1 exists from the
    /// start, version 2 is written by the model.
    fn value_at(seq: u64) -> Option<u64> {
        (seq >= 1).then(|| seq.min(2))
    }

    /// A writer puts version 2 and flushes it; a compactor then keeps only
    /// the newest version in the tables; a reader reads the key with `load`.
    fn run(load: fn(&Published<Toy>) -> (Arc<Toy>, u64)) {
        loom::model(move || {
            let mem = Arc::new(Mem(AtomicU64::new(0)));
            let initial = Toy {
                mem: Arc::clone(&mem),
                tables: vec![1],
            };
            let read = Arc::new(Published::new(Arc::new(initial), 1));
            // The single-writer mutex: active memtable and table versions.
            let state = Arc::new(Mutex::new((mem, vec![1u64])));

            let writer = {
                let (read, state) = (Arc::clone(&read), Arc::clone(&state));
                thread::spawn(move || {
                    let mut st = state.lock().unwrap();
                    st.0.0.store(2, Ordering::Release); // memtable insert
                    read.publish_seq(2);
                    // Flush: the memtable becomes a table, a new one starts.
                    st.1.insert(0, 2);
                    st.0 = Arc::new(Mem(AtomicU64::new(0)));
                    let sv = Toy {
                        mem: Arc::clone(&st.0),
                        tables: st.1.clone(),
                    };
                    read.install(Arc::new(sv));
                })
            };
            let compactor = {
                let (read, state) = (Arc::clone(&read), Arc::clone(&state));
                thread::spawn(move || {
                    let mut st = state.lock().unwrap();
                    if st.1.len() > 1 {
                        st.1.truncate(1); // keep only the newest version
                        let sv = Toy {
                            mem: Arc::clone(&st.0),
                            tables: st.1.clone(),
                        };
                        read.install(Arc::new(sv));
                    }
                })
            };

            let before = read.visible_seq.load(Ordering::Acquire);
            let (sv, seq) = load(&read);
            let got = sv.get(seq);
            let after = read.visible_seq.load(Ordering::Acquire);
            assert!(
                (before..=after).any(|s| value_at(s) == got),
                "read {got:?}, valid values were those at seq {before}..={after}"
            );

            writer.join().unwrap();
            compactor.join().unwrap();
        });
    }

    #[test]
    fn loom_reads_with_a_guard_see_a_valid_value() {
        run(|p| {
            let (guard, seq) = p.load();
            (Arc::clone(&guard), seq)
        });
    }

    #[test]
    fn loom_reads_with_load_full_see_a_valid_value() {
        run(Published::load_full);
    }

    /// Loading the sequence number before the SuperVersion can miss the key:
    /// the reader's version was compacted away. Proves the model sees the bug.
    #[test]
    #[should_panic(expected = "valid values")]
    fn loom_reversed_load_order_misses_keys() {
        run(|p| {
            let seq = p.visible_seq.load(Ordering::Acquire);
            (p.current.load_full(), seq)
        });
    }
}
