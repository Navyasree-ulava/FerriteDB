//! Snapshots: sequence numbers registered so that compaction keeps what a
//! read at them can see.
//!
//! # The protocol
//!
//! [`SnapshotList`] maps each registered sequence number to the number of
//! live [`Snapshot`]s at it. Two operations use its lock:
//!
//! * **Taking a snapshot** locks the list, loads the visible sequence number
//!   (`Acquire`) *while holding the lock*, registers it and unlocks.
//! * **Picking a compaction**: right after `compaction::pick`, still under
//!   `state`, the compaction thread locks the list and computes
//!   `smallest = min(oldest registered, visible)`, loading the visible number
//!   under the list lock too. The merge keeps every version newer than
//!   `smallest` and the newest one at or below it.
//!
//! Why this is enough: the two critical sections are ordered by the lock.
//! If the snapshot registered first, the compaction sees it, so
//! `smallest <= s` and the newest version at or below `s` survives. If the
//! compaction went first and loaded `V`, the snapshot's later load returns
//! `s >= V` (the visible number never decreases, and the lock carries the
//! compaction's load to the snapshot's). The newest version at or below `s`
//! is then either newer than `V`, and kept, or the newest at or below `V`,
//! and kept. Compactions picked later see the registration.
//!
//! The bug the lock prevents: loading the number *before* taking the lock.
//! A compaction can then run in between, see neither the snapshot nor the
//! old number, and discard the version the snapshot needs. The loom models
//! below check both orders.
//!
//! # Reading at a snapshot
//!
//! A snapshot read fixes its sequence number first and loads the
//! SuperVersion later, the opposite of the order an ordinary read must use
//! (see [`crate::super_version`]). It is safe only because the number is
//! registered: every SuperVersion installed after the registration was built
//! by compactions that kept the newest version at or below it. And the
//! loaded SuperVersion holds every write at or below the number, because its
//! publication (`Release`) followed the memtable insert, which followed the
//! install of the SuperVersion owning that memtable.
//!
//! An iterator returned by [`Snapshot::scan`] holds its own SuperVersion,
//! whose memtables and files never change and whose files are not deleted
//! while it is held. Registration is needed only until that SuperVersion is
//! loaded, so the iterator stays correct after its `Snapshot` is dropped.
//!
//! Lock order: `state`, then the snapshot list, which is a leaf. Taking or
//! dropping a snapshot never takes `state`.

use std::collections::BTreeMap;
use std::fmt;
use std::ops::RangeBounds;

use ferrite_core::{Result, SeqNo};

use crate::db::Db;
use crate::db_iter::DbIterator;

#[cfg(loom)]
use loom::sync::Mutex;
#[cfg(not(loom))]
use std::sync::Mutex;

/// The registered snapshot sequence numbers, each with its count of live
/// snapshots.
pub(crate) struct SnapshotList {
    seqs: Mutex<BTreeMap<u64, usize>>,
}

impl SnapshotList {
    pub(crate) fn new() -> Self {
        SnapshotList {
            seqs: Mutex::new(BTreeMap::new()),
        }
    }

    /// Registers a new snapshot at the visible sequence number, which
    /// `load_visible` reads while the list is locked, and returns it.
    pub(crate) fn acquire(&self, load_visible: impl FnOnce() -> u64) -> u64 {
        let mut seqs = self.seqs.lock().unwrap_or_else(|e| e.into_inner());
        // Loaded under the lock: see the module docs.
        let seq = load_visible();
        *seqs.entry(seq).or_insert(0) += 1;
        seq
    }

    /// Registers one more snapshot at `seq`. Only safe for a number that is
    /// already registered (cloning a live snapshot), because nothing stops a
    /// compaction from having discarded what a new number needs.
    pub(crate) fn register(&self, seq: u64) {
        let mut seqs = self.seqs.lock().unwrap_or_else(|e| e.into_inner());
        *seqs.entry(seq).or_insert(0) += 1;
    }

    /// Releases one snapshot at `seq`.
    pub(crate) fn release(&self, seq: u64) {
        let mut seqs = self.seqs.lock().unwrap_or_else(|e| e.into_inner());
        match seqs.get_mut(&seq) {
            Some(1) => {
                seqs.remove(&seq);
            }
            Some(n) => *n -= 1,
            None => debug_assert!(false, "released an unregistered snapshot {seq}"),
        }
    }

    /// The oldest sequence number a read may still use: the oldest snapshot,
    /// or the visible number (read by `load_visible` under the lock) if that
    /// is older or there is no snapshot. Called with `state` held.
    pub(crate) fn smallest(&self, load_visible: impl FnOnce() -> u64) -> u64 {
        let seqs = self.seqs.lock().unwrap_or_else(|e| e.into_inner());
        let visible = load_visible();
        seqs.keys()
            .next()
            .map_or(visible, |&oldest| oldest.min(visible))
    }

    /// The number of live snapshots and the oldest one's sequence number.
    pub(crate) fn summary(&self) -> (usize, Option<u64>) {
        let seqs = self.seqs.lock().unwrap_or_else(|e| e.into_inner());
        (seqs.values().sum(), seqs.keys().next().copied())
    }
}

impl fmt::Debug for SnapshotList {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (live, oldest) = self.summary();
        f.debug_struct("SnapshotList")
            .field("live", &live)
            .field("oldest", &oldest)
            .finish()
    }
}

/// A consistent read-only view of the database as of one sequence number.
///
/// Reads through a snapshot see every write that was visible when it was
/// taken and nothing later, however long it is held. While it lives,
/// compaction keeps the versions it can see, so holding one for a long time
/// under heavy overwrites grows the database. Cloning registers another
/// snapshot at the same number; dropping releases it.
///
/// A snapshot borrows its [`Db`] and cannot outlive it:
///
/// ```compile_fail
/// use ferrite_lsm::{Db, Options, Snapshot};
///
/// fn outlive() -> Snapshot<'static> {
///     let db = Db::open("path/to/db", Options::default()).unwrap();
///     db.snapshot() // error[E0515]: the snapshot borrows the local `db`
/// }
/// ```
pub struct Snapshot<'db> {
    db: &'db Db,
    seq: SeqNo,
}

impl<'db> Snapshot<'db> {
    pub(crate) fn new(db: &'db Db, seq: SeqNo) -> Self {
        Snapshot { db, seq }
    }

    /// The database this snapshot belongs to.
    pub(crate) fn db(&self) -> &'db Db {
        self.db
    }

    /// The sequence number this snapshot reads at, as a [`SeqNo`].
    pub(crate) fn seqno(&self) -> SeqNo {
        self.seq
    }

    /// The sequence number this snapshot reads at.
    pub fn sequence(&self) -> u64 {
        self.seq.get()
    }

    /// Reads `key` as of the snapshot.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        // The SuperVersion is loaded after the number was fixed, which is
        // safe because the number is registered: see the module docs.
        let inner = &self.db.inner;
        let sv = inner.current_super_version();
        inner.get_at(&sv, self.seq, key.as_ref())
    }

    /// Iterates the keys in `range` in order, as of the snapshot. The
    /// iterator may outlive the snapshot (not the `Db`) and keeps reading
    /// as of the snapshot's number.
    pub fn scan<K: AsRef<[u8]>>(&self, range: impl RangeBounds<K>) -> Result<DbIterator> {
        let inner = &self.db.inner;
        // Owned, so the iterator no longer needs the registration once it
        // holds the SuperVersion.
        let sv = inner.current_super_version_full();
        inner.scan_at(sv, self.seq, range)
    }
}

impl Clone for Snapshot<'_> {
    fn clone(&self) -> Self {
        // `self` keeps the number registered, so registering it again is safe.
        self.db.inner.snapshots.register(self.seq.get());
        Snapshot {
            db: self.db,
            seq: self.seq,
        }
    }
}

impl Drop for Snapshot<'_> {
    fn drop(&mut self) {
        self.db.inner.snapshots.release(self.seq.get());
    }
}

impl fmt::Debug for Snapshot<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Snapshot")
            .field("sequence", &self.seq.get())
            .finish_non_exhaustive()
    }
}

/// Model checks of snapshot registration against compaction. Run with
/// `RUSTFLAGS="--cfg loom"`; see `docs/TESTING.md`.
#[cfg(all(test, loom))]
mod loom_tests {
    use std::sync::Arc;

    use loom::sync::atomic::{AtomicU64, Ordering};
    use loom::thread;

    use super::*;
    use crate::super_version::Published;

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

    /// The value of the key at `seq`: version 1 exists from the start,
    /// version 2 is written by the model.
    fn value_at(seq: u64) -> Option<u64> {
        (seq >= 1).then(|| seq.min(2))
    }

    /// A writer puts version 2 and flushes it; a compactor computes the
    /// oldest readable number through the real `SnapshotList` and keeps what
    /// the merge rule keeps; the main thread takes a snapshot with `take`,
    /// then loads the SuperVersion and reads at the snapshot's number.
    fn run(take: fn(&SnapshotList, &Published<Toy>) -> u64) {
        loom::model(move || {
            let mem = Arc::new(Mem(AtomicU64::new(0)));
            let initial = Toy {
                mem: Arc::clone(&mem),
                tables: vec![1],
            };
            let read = Arc::new(Published::new(Arc::new(initial), 1));
            let snapshots = Arc::new(SnapshotList::new());
            // The `state` mutex: active memtable and table versions.
            let state = Arc::new(loom::sync::Mutex::new((mem, vec![1u64])));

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
                let (read, state, snapshots) = (
                    Arc::clone(&read),
                    Arc::clone(&state),
                    Arc::clone(&snapshots),
                );
                thread::spawn(move || {
                    let mut st = state.lock().unwrap();
                    if st.1.len() > 1 {
                        // Under `state`, as right after `pick`.
                        let smallest = snapshots.smallest(|| read.visible_seq());
                        // Keep versions newer than `smallest` and the newest
                        // one at or below it.
                        let base = st.1.iter().copied().find(|&s| s <= smallest);
                        st.1.retain(|&s| s > smallest || Some(s) == base);
                        let sv = Toy {
                            mem: Arc::clone(&st.0),
                            tables: st.1.clone(),
                        };
                        read.install(Arc::new(sv));
                    }
                })
            };

            let seq = take(&snapshots, &read);
            let got = read.current_full().get(seq);
            assert_eq!(got, value_at(seq), "read at snapshot {seq}");
            snapshots.release(seq);

            writer.join().unwrap();
            compactor.join().unwrap();
        });
    }

    #[test]
    fn loom_snapshot_reads_see_their_version() {
        run(|snapshots, read| snapshots.acquire(|| read.visible_seq()));
    }

    /// Loading the number before taking the list lock lets a compaction
    /// discard the snapshot's version. Proves the model sees the bug.
    #[test]
    #[should_panic(expected = "read at snapshot")]
    fn loom_loading_the_number_outside_the_lock_loses_versions() {
        run(|snapshots, read| {
            let seq = read.visible_seq();
            snapshots.register(seq);
            seq
        });
    }
}
