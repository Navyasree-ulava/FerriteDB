//! A count-down latch for concurrent memtable inserts within a write group.
//!
//! The group leader [`add`](Latch::add)s one count per follower it hands an
//! insert to; each follower [`count_down`](Latch::count_down)s once its batch
//! is in the memtable (or its insert failed); the leader
//! [`wait`](Latch::wait)s for zero before it publishes the group's sequence
//! number. The `Release` decrement and the `Acquire` load that sees zero make
//! every follower's insert happen before the leader's `Release` store of the
//! visible sequence number, so a reader that sees the number sees the data.
//!
//! Under `cfg(loom)` the primitives are loom's, and the models below check
//! that rule with the real [`Published`](crate::super_version::Published).

#[cfg(not(loom))]
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
#[cfg(not(loom))]
use std::sync::{Condvar, Mutex};

#[cfg(loom)]
use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
#[cfg(loom)]
use loom::sync::{Condvar, Mutex};

/// Spins before blocking: a follower's insert is usually short.
#[cfg(not(loom))]
const SPINS: usize = 1 << 10;

#[derive(Debug)]
pub(crate) struct Latch {
    remaining: AtomicUsize,
    failed: AtomicBool,
    lock: Mutex<()>,
    zero: Condvar,
}

impl Latch {
    pub(crate) fn new() -> Latch {
        Latch {
            remaining: AtomicUsize::new(0),
            failed: AtomicBool::new(false),
            lock: Mutex::new(()),
            zero: Condvar::new(),
        }
    }

    /// Adds one outstanding insert. Call before handing the insert out.
    pub(crate) fn add(&self) {
        self.remaining.fetch_add(1, Ordering::Relaxed);
    }

    /// Marks one insert finished; `ok` is false if it failed or panicked.
    pub(crate) fn count_down(&self, ok: bool) {
        if !ok {
            // Ordered before the leader's read by the decrement below.
            self.failed.store(true, Ordering::Relaxed);
        }
        if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            // Taking the lock orders this notify after a waiter's check.
            let _g = self.lock.lock().unwrap_or_else(|e| e.into_inner());
            self.zero.notify_all();
        }
    }

    /// Blocks until every insert added so far has counted down. Returns
    /// whether all of them succeeded. Every insert happens before the return.
    pub(crate) fn wait(&self) -> bool {
        #[cfg(not(loom))]
        for _ in 0..SPINS {
            if self.remaining.load(Ordering::Acquire) == 0 {
                return !self.failed.load(Ordering::Relaxed);
            }
            std::hint::spin_loop();
        }
        let mut g = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        while self.remaining.load(Ordering::Acquire) != 0 {
            g = self.zero.wait(g).unwrap_or_else(|e| e.into_inner());
        }
        drop(g);
        !self.failed.load(Ordering::Relaxed)
    }
}

/// Model checks of the publish-after-latch rule. Run with
/// `RUSTFLAGS="--cfg loom"`; see `docs/TESTING.md`.
#[cfg(all(test, loom))]
mod loom_tests {
    use std::sync::Arc;

    use loom::sync::atomic::AtomicU64;
    use loom::thread;

    use super::*;
    use crate::super_version::Published;

    /// A leader and a follower each insert one entry (sequence numbers 1 and
    /// 2) into a toy memtable; a reader checks that every entry at or below
    /// the visible number is present. The inserts are `Relaxed`, so only the
    /// latch can order them before the publish. `follower_ok` false models a
    /// follower whose insert panicked.
    fn run(leader_waits: bool, follower_ok: bool) {
        loom::model(move || {
            let mem = Arc::new([AtomicU64::new(0), AtomicU64::new(0)]);
            let read = Arc::new(Published::new(Arc::new(()), 0));
            let latch = Arc::new(Latch::new());
            latch.add(); // the leader hands the follower its insert

            let follower = {
                let (mem, latch) = (Arc::clone(&mem), Arc::clone(&latch));
                thread::spawn(move || {
                    if follower_ok {
                        mem[1].store(2, Ordering::Relaxed);
                    }
                    latch.count_down(follower_ok);
                })
            };
            let leader = {
                let (mem, read, latch) = (Arc::clone(&mem), Arc::clone(&read), Arc::clone(&latch));
                thread::spawn(move || {
                    mem[0].store(1, Ordering::Relaxed);
                    if !leader_waits || latch.wait() {
                        read.publish_seq(2);
                    }
                })
            };

            let (_, seq) = read.load_full();
            for (i, entry) in mem.iter().enumerate() {
                let want = i as u64 + 1;
                if want <= seq {
                    assert_eq!(entry.load(Ordering::Relaxed), want, "visible but missing");
                }
            }

            follower.join().unwrap();
            leader.join().unwrap();
            if !follower_ok {
                assert_eq!(read.load_full().1, 0, "a failed group was published");
            }
        });
    }

    #[test]
    fn loom_publish_after_latch_shows_every_insert() {
        run(true, true);
    }

    #[test]
    fn loom_a_failed_follower_keeps_the_group_invisible() {
        run(true, false);
    }

    /// Publishing without waiting for the latch exposes a missing entry.
    /// Proves the model sees the bug.
    #[test]
    #[should_panic(expected = "visible but missing")]
    fn loom_publish_before_latch_misses_entries() {
        run(false, true);
    }
}
