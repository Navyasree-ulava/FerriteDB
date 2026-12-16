//! Group commit: several writers share one WAL record and one sync.
//!
//! [`GatedFs`] holds the first WAL sync until the test has queued the
//! writers it wants behind the blocked leader, which makes the grouping
//! deterministic.

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use ferrite_core::fs::{
    CrashMode, FileLock, FileSystem, MemFs, RandomAccessFile, SequentialFile, WritableFile,
};
use ferrite_core::{Error, Result};
use ferrite_wal::{LogReader, RecoveryMode};

use crate::filename::FileKind;
use crate::{Db, Durability, Options, WriteBatch};

pub(crate) const DIR: &str = "/db";
const TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Debug, Default)]
struct GateState {
    /// The next WAL sync blocks until `release`.
    armed: bool,
    blocked: bool,
    /// Every later WAL sync and flush fails.
    fail: bool,
    /// Every later WAL sync panics.
    panic: bool,
    syncs: usize,
    flushes: usize,
}

#[derive(Debug, Default)]
pub(crate) struct Gate {
    state: Mutex<GateState>,
    changed: Condvar,
}

impl Gate {
    fn lock(&self) -> MutexGuard<'_, GateState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn arm(&self) {
        self.lock().armed = true;
    }

    fn fail_from_now_on(&self) {
        self.lock().fail = true;
    }

    pub(crate) fn panic_from_now_on(&self) {
        self.lock().panic = true;
    }

    pub(crate) fn wait_until_blocked(&self) {
        let st = self.lock();
        let (st, timeout) = self
            .changed
            .wait_timeout_while(st, TIMEOUT, |st| !st.blocked)
            .unwrap();
        assert!(!timeout.timed_out() && st.blocked, "no WAL sync blocked");
    }

    pub(crate) fn release(&self) {
        self.lock().blocked = false;
        self.changed.notify_all();
    }

    pub(crate) fn syncs(&self) -> usize {
        self.lock().syncs
    }

    fn flushes(&self) -> usize {
        self.lock().flushes
    }

    fn on_sync(&self) -> Result<()> {
        let mut st = self.lock();
        if st.fail {
            return Err(Error::from(std::io::Error::other(
                "injected WAL sync error",
            )));
        }
        if st.panic {
            drop(st);
            panic!("injected panic in WAL sync");
        }
        st.syncs += 1;
        if st.armed {
            st.armed = false;
            st.blocked = true;
            self.changed.notify_all();
            while st.blocked {
                st = self.changed.wait(st).unwrap();
            }
        }
        Ok(())
    }

    fn on_flush(&self) -> Result<()> {
        let mut st = self.lock();
        if st.fail {
            return Err(Error::from(std::io::Error::other(
                "injected WAL flush error",
            )));
        }
        st.flushes += 1;
        Ok(())
    }
}

/// A [`MemFs`] whose WAL files report to a [`Gate`].
#[derive(Debug)]
struct GatedFs {
    inner: Arc<MemFs>,
    gate: Arc<Gate>,
}

#[derive(Debug)]
struct GatedWal {
    inner: Box<dyn WritableFile>,
    gate: Arc<Gate>,
}

impl WritableFile for GatedWal {
    fn append(&mut self, data: &[u8]) -> Result<()> {
        self.inner.append(data)
    }
    fn flush(&mut self) -> Result<()> {
        self.gate.on_flush()?;
        self.inner.flush()
    }
    fn sync(&mut self) -> Result<()> {
        self.gate.on_sync()?;
        self.inner.sync()
    }
}

fn is_wal(path: &Path) -> bool {
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    matches!(FileKind::parse(name), Some(FileKind::Wal(_)))
}

impl FileSystem for GatedFs {
    fn create_dir_all(&self, path: &Path) -> Result<()> {
        self.inner.create_dir_all(path)
    }
    fn create(&self, path: &Path) -> Result<Box<dyn WritableFile>> {
        let file = self.inner.create(path)?;
        if !is_wal(path) {
            return Ok(file);
        }
        Ok(Box::new(GatedWal {
            inner: file,
            gate: Arc::clone(&self.gate),
        }))
    }
    fn open_sequential(&self, path: &Path) -> Result<Box<dyn SequentialFile>> {
        self.inner.open_sequential(path)
    }
    fn open_random_access(&self, path: &Path) -> Result<Arc<dyn RandomAccessFile>> {
        self.inner.open_random_access(path)
    }
    fn exists(&self, path: &Path) -> bool {
        self.inner.exists(path)
    }
    fn file_size(&self, path: &Path) -> Result<u64> {
        self.inner.file_size(path)
    }
    fn list_dir(&self, path: &Path) -> Result<Vec<String>> {
        self.inner.list_dir(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<()> {
        self.inner.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> Result<()> {
        self.inner.remove_file(path)
    }
    fn sync_dir(&self, path: &Path) -> Result<()> {
        self.inner.sync_dir(path)
    }
    fn lock_file(&self, path: &Path) -> Result<FileLock> {
        self.inner.lock_file(path)
    }
}

pub(crate) fn open_gated(opts: Options) -> (Arc<MemFs>, Arc<Gate>, Db) {
    let mem = Arc::new(MemFs::new());
    let gate = Arc::new(Gate::default());
    let fs = Arc::new(GatedFs {
        inner: Arc::clone(&mem),
        gate: Arc::clone(&gate),
    });
    let db = Db::open_with_fs(fs, DIR, opts).unwrap();
    (mem, gate, db)
}

pub(crate) fn open_mem(fs: &Arc<MemFs>, opts: Options) -> Db {
    Db::open_with_fs(fs.clone() as Arc<dyn FileSystem>, DIR, opts).unwrap()
}

/// Every record in the WAL files now in the directory, oldest first.
pub(crate) fn wal_records(fs: &MemFs) -> Vec<WriteBatch> {
    let mut wals: Vec<u64> = fs
        .list_dir(Path::new(DIR))
        .unwrap()
        .iter()
        .filter_map(|name| match FileKind::parse(name) {
            Some(FileKind::Wal(n)) => Some(n),
            _ => None,
        })
        .collect();
    wals.sort_unstable();
    let mut records = Vec::new();
    for n in wals {
        let path = Path::new(DIR).join(FileKind::Wal(n).file_name());
        let file = fs.open_sequential(&path).unwrap();
        let mut reader = LogReader::new(file, RecoveryMode::AbsoluteConsistency);
        while let Some(record) = reader.read_record().unwrap() {
            records.push(WriteBatch::from_encoded(record).unwrap());
        }
    }
    records
}

pub(crate) fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < TIMEOUT, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn put_with(db: &Db, key: &str, durability: Durability) -> Result<()> {
    let mut b = WriteBatch::new();
    b.put(key, "v");
    db.write_with(&b, durability)
}

/// Blocks a Sync write in its WAL sync, queues `followers` behind it one at
/// a time (so the queue order is known), releases the sync and waits for
/// everyone. Returns each follower's result.
fn run_behind_blocked_sync(db: &Db, gate: &Gate, followers: &[Durability]) -> Vec<Result<()>> {
    run_behind_blocked_sync_then(db, gate, followers, || {})
        .into_iter()
        .map(|r| r.expect("no follower panics"))
        .collect()
}

/// Like `run_behind_blocked_sync`, running `before_release` just before the
/// blocked sync is released; a follower that panicked gives `Err`.
fn run_behind_blocked_sync_then(
    db: &Db,
    gate: &Gate,
    followers: &[Durability],
    before_release: impl FnOnce(),
) -> Vec<std::thread::Result<Result<()>>> {
    gate.arm();
    std::thread::scope(|s| {
        let leader = s.spawn(|| put_with(db, "leader", Durability::Sync));
        gate.wait_until_blocked();
        let handles: Vec<_> = followers
            .iter()
            .enumerate()
            .map(|(i, &d)| {
                let h = s.spawn(move || put_with(db, &format!("f{i}"), d));
                wait_for("the follower to queue", || db.inner.queue_len() == i + 2);
                h
            })
            .collect();
        before_release();
        gate.release();
        leader.join().unwrap().unwrap();
        handles.into_iter().map(|h| h.join()).collect()
    })
}

#[test]
fn nine_writers_need_two_syncs() {
    let (mem, gate, db) = open_gated(Options::default());
    let results = run_behind_blocked_sync(&db, &gate, &[Durability::Sync; 8]);
    assert!(results.iter().all(Result::is_ok), "{results:?}");

    assert_eq!(gate.syncs(), 2, "the eight followers share one sync");
    assert_eq!(gate.flushes(), 0);
    let records = wal_records(&mem);
    assert_eq!(records.len(), 2);
    assert_eq!(records[1].len(), 8);
    assert_eq!(db.get("leader").unwrap().as_deref(), Some(&b"v"[..]));
    for i in 0..8 {
        assert_eq!(db.get(format!("f{i}")).unwrap().as_deref(), Some(&b"v"[..]));
    }
    assert_eq!(db.inner.queue_len(), 0);
}

#[test]
fn write_path_counters_match_known_groups() {
    for concurrent in [true, false] {
        let (_mem, gate, db) = open_gated(Options {
            concurrent_memtable_writes: concurrent,
            ..Options::default()
        });
        // A group of one (the blocked leader), then one group of eight. The
        // pause makes sure the followers measurably wait.
        let results = run_behind_blocked_sync_then(&db, &gate, &[Durability::Sync; 8], || {
            std::thread::sleep(Duration::from_millis(20));
        });
        assert!(results.iter().all(|r| matches!(r, Ok(Ok(())))));
        let s = db.stats();
        assert_eq!(s.write_groups, 2);
        assert_eq!(s.grouped_writers, 9);
        assert_eq!(s.concurrent_insert_groups, u64::from(concurrent));
        assert!(s.follower_wait_nanos > 0);
        if !concurrent {
            assert_eq!(s.leader_latch_wait_nanos, 0);
        }

        // A lone writer is a group of one and waits for nobody.
        put_with(&db, "alone", Durability::Sync).unwrap();
        let after = db.stats();
        assert_eq!(after.write_groups, 3);
        assert_eq!(after.grouped_writers, 10);
        assert_eq!(after.concurrent_insert_groups, s.concurrent_insert_groups);
        assert_eq!(after.follower_wait_nanos, s.follower_wait_nanos);
        assert_eq!(after.leader_latch_wait_nanos, s.leader_latch_wait_nanos);

        // Flush requests are not write groups.
        db.flush().unwrap();
        assert_eq!(db.stats().write_groups, 3);
    }
}

#[test]
fn writers_that_end_up_leading_are_not_counted_as_followers() {
    let (_mem, gate, db) = open_gated(Options::default());
    // Neither queued writer can join the group ahead of it, so both wait in
    // the queue and then lead a group of one.
    let results = run_behind_blocked_sync(&db, &gate, &[Durability::Buffered, Durability::Sync]);
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    let s = db.stats();
    assert_eq!(s.write_groups, 3);
    assert_eq!(s.grouped_writers, 3);
    assert_eq!(s.concurrent_insert_groups, 0);
    assert_eq!(s.follower_wait_nanos, 0);
    assert_eq!(s.leader_latch_wait_nanos, 0);
}

#[test]
fn a_failed_group_is_not_counted() {
    let (_mem, gate, db) = open_gated(Options::default());
    run_behind_blocked_sync_then(&db, &gate, &[Durability::Sync; 8], || {
        gate.fail_from_now_on();
    });
    // Only the blocked leader's own group committed.
    let s = db.stats();
    assert_eq!(s.write_groups, 1);
    assert_eq!(s.grouped_writers, 1);
    assert_eq!(s.concurrent_insert_groups, 0);
}

#[test]
fn a_sync_follower_does_not_join_a_buffered_leader() {
    let (mem, gate, db) = open_gated(Options::default());
    let results = run_behind_blocked_sync(&db, &gate, &[Durability::Buffered, Durability::Sync]);
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    // Leader; the Buffered write alone (flushed, not synced); the Sync one.
    assert_eq!(gate.syncs(), 2);
    assert_eq!(gate.flushes(), 1);
    assert_eq!(wal_records(&mem).len(), 3);
}

#[test]
fn weaker_followers_join_a_stronger_leader() {
    let (mem, gate, db) = open_gated(Options::default());
    let results = run_behind_blocked_sync(
        &db,
        &gate,
        &[Durability::Sync, Durability::Buffered, Durability::None],
    );
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    // Leader; then one group synced once, the unlogged write logged with it.
    assert_eq!(gate.syncs(), 2);
    assert_eq!(gate.flushes(), 0);
    let records = wal_records(&mem);
    assert_eq!(records.len(), 2);
    assert_eq!(records[1].len(), 3);
}

#[test]
fn a_flush_request_ends_a_group() {
    let (mem, gate, db) = open_gated(Options::default());
    gate.arm();
    std::thread::scope(|s| {
        let leader = s.spawn(|| put_with(&db, "leader", Durability::Sync));
        gate.wait_until_blocked();
        let a = s.spawn(|| put_with(&db, "a", Durability::Sync));
        wait_for("a to queue", || db.inner.queue_len() == 2);
        let flush = s.spawn(|| db.flush());
        wait_for("the flush to queue", || db.inner.queue_len() == 3);
        let b = s.spawn(|| put_with(&db, "b", Durability::Sync));
        wait_for("b to queue", || db.inner.queue_len() == 4);
        gate.release();
        for h in [leader, a, flush, b] {
            h.join().unwrap().unwrap();
        }
    });
    // The flush wrote "leader" and "a" to a table and started a new WAL,
    // which holds only "b".
    assert_eq!(gate.syncs(), 3);
    let records = wal_records(&mem);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].len(), 1);
    assert_eq!(db.num_table_files(), 1);
    for k in ["leader", "a", "b"] {
        assert!(db.get(k).unwrap().is_some(), "{k}");
    }
}

#[test]
fn a_wal_error_fails_the_whole_group_and_later_writes() {
    let (_mem, gate, db) = open_gated(Options::default());
    let results: Vec<_> = run_behind_blocked_sync_then(&db, &gate, &[Durability::Sync; 8], || {
        gate.fail_from_now_on();
    })
    .into_iter()
    .map(|r| r.expect("no follower panics"))
    .collect();
    // The leader's own sync was already under way and succeeded.
    assert_eq!(results.len(), 8);
    for r in &results {
        let e = r.as_ref().unwrap_err();
        assert!(e.to_string().contains("injected"), "{e}");
    }
    assert!(db.put("later", "v").is_err());
    assert!(db.flush().is_err());
    assert_eq!(db.get("leader").unwrap().as_deref(), Some(&b"v"[..]));
    for i in 0..8 {
        assert_eq!(db.get(format!("f{i}")).unwrap(), None);
    }
    assert_eq!(db.inner.queue_len(), 0);
}

#[test]
fn a_panicking_leader_hands_leadership_on_and_fails_its_group() {
    let (_mem, gate, db) = open_gated(Options::default());
    let results = run_behind_blocked_sync_then(&db, &gate, &[Durability::Sync; 8], || {
        gate.panic_from_now_on();
    });
    // The follower that led the second group panicked; the other seven
    // were in its group and got an error instead of hanging.
    let panicked = results.iter().filter(|r| r.is_err()).count();
    assert_eq!(panicked, 1);
    for r in results.iter().filter_map(|r| r.as_ref().ok()) {
        let e = r.as_ref().unwrap_err();
        assert!(e.to_string().contains("panicked"), "{e}");
    }
    assert_eq!(db.inner.queue_len(), 0);
    // The panic may have left part of the group behind, so writes stop.
    assert!(db.put("later", "v").is_err());
    assert_eq!(db.get("leader").unwrap().as_deref(), Some(&b"v"[..]));
}

#[test]
fn a_panicking_follower_insert_fails_the_group_without_publishing_it() {
    let (_mem, gate, db) = open_gated(Options::default());
    let results = run_behind_blocked_sync_then(&db, &gate, &[Durability::Sync; 8], || {
        db.inner
            .panic_in_follower_insert
            .store(true, Ordering::SeqCst);
    });
    assert_eq!(db.inner.concurrent_groups.load(Ordering::SeqCst), 1);
    // The first follower led the second group and inserted its own batch;
    // the seven behind it panicked half-way through theirs. The leader did
    // not hang: it got an error, and so did nobody else (they panicked).
    let panicked = results.iter().filter(|r| r.is_err()).count();
    assert_eq!(panicked, 7);
    let e = results[0].as_ref().unwrap().as_ref().unwrap_err();
    assert!(e.to_string().contains("failed while inserting"), "{e}");
    assert_eq!(db.inner.queue_len(), 0);
    // Nothing of the group became visible, though parts are in the memtable.
    assert_eq!(db.inner.super_version().1.get(), 1);
    for i in 0..8 {
        assert_eq!(db.get(format!("f{i}")).unwrap(), None, "f{i}");
    }
    assert_eq!(db.scan::<&str>(..).unwrap().count(), 1);
    // And the database refuses writes from now on.
    db.inner
        .panic_in_follower_insert
        .store(false, Ordering::SeqCst);
    let e = db.put("later", "v").unwrap_err();
    assert!(e.to_string().contains("failed while inserting"), "{e}");
    assert!(db.flush().is_err());
    assert_eq!(db.get("leader").unwrap().as_deref(), Some(&b"v"[..]));
}

#[test]
fn concurrent_memtable_writes_off_gives_the_same_results() {
    let run = |concurrent: bool| {
        let (mem, gate, db) = open_gated(Options {
            concurrent_memtable_writes: concurrent,
            ..Options::default()
        });
        let followers = [
            Durability::Sync,
            Durability::Buffered,
            Durability::None,
            Durability::Sync,
        ];
        let results = run_behind_blocked_sync(&db, &gate, &followers);
        assert!(results.iter().all(Result::is_ok), "{results:?}");
        let groups = db.inner.concurrent_groups.load(Ordering::SeqCst);
        assert_eq!(groups, usize::from(concurrent));
        let records: Vec<Vec<u8>> = wal_records(&mem)
            .iter()
            .map(|r| r.encoded().to_vec())
            .collect();
        let contents: Vec<_> = db.scan::<&str>(..).unwrap().map(Result::unwrap).collect();
        (records, contents, db.inner.super_version().1)
    };
    let on = run(true);
    let off = run(false);
    assert_eq!(on.1.len(), 5);
    assert_eq!(on, off);
}

/// Commits one group at the production threshold, made of a leader with a
/// `leader_bytes` batch and one follower per entry of `follower_bytes` (sizes
/// as `WriteBatch::approximate_bytes`). Returns `concurrent_insert_groups`.
fn concurrent_inserts_for_group(leader_bytes: usize, follower_bytes: &[usize]) -> u64 {
    let (_mem, gate, db) = open_gated(Options::default());
    db.inner
        .concurrent_insert_min_bytes
        .store(super::db::CONCURRENT_INSERT_MIN_BYTES, Ordering::SeqCst);
    let batches: Vec<WriteBatch> = std::iter::once(&leader_bytes)
        .chain(follower_bytes)
        .enumerate()
        .map(|(i, &size)| {
            let key = format!("k{i}");
            let len = (0..size)
                .rev()
                .find(|&len| {
                    let mut b = WriteBatch::new();
                    b.put(&key, vec![b'v'; len]);
                    b.approximate_bytes() <= size
                })
                .unwrap();
            let mut b = WriteBatch::new();
            b.put(&key, vec![b'v'; len]);
            assert_eq!(b.approximate_bytes(), size);
            b
        })
        .collect();
    gate.arm();
    std::thread::scope(|s| {
        let db = &db;
        let mut handles = vec![s.spawn(|| put_with(db, "blocker", Durability::Sync))];
        gate.wait_until_blocked();
        for b in &batches {
            handles.push(s.spawn(move || db.write_with(b, Durability::Sync)));
            let queued = handles.len();
            wait_for("the writer to queue", || db.inner.queue_len() == queued);
        }
        gate.release();
        for h in handles {
            h.join().unwrap().unwrap();
        }
    });
    let s = db.stats();
    assert_eq!(s.write_groups, 2);
    assert_eq!(s.grouped_writers, 2 + follower_bytes.len() as u64);
    for i in 0..batches.len() {
        assert!(db.get(format!("k{i}")).unwrap().is_some(), "k{i}");
    }
    s.concurrent_insert_groups
}

#[test]
fn a_group_under_the_threshold_is_inserted_by_the_leader() {
    let t = super::db::CONCURRENT_INSERT_MIN_BYTES;
    assert_eq!(concurrent_inserts_for_group(100, &[100; 4]), 0);
    assert_eq!(concurrent_inserts_for_group(100, &[t - 1]), 0);
    // The leader's own batch does not count.
    assert_eq!(concurrent_inserts_for_group(t, &[100]), 0);
}

#[test]
fn a_group_at_or_over_the_threshold_inserts_in_parallel() {
    let t = super::db::CONCURRENT_INSERT_MIN_BYTES;
    assert_eq!(concurrent_inserts_for_group(100, &[t]), 1);
    assert_eq!(concurrent_inserts_for_group(100, &[t + 1]), 1);
    // The followers count together.
    assert_eq!(concurrent_inserts_for_group(100, &[t / 2; 2]), 1);
}

const THREADS: usize = 8;

fn key(thread: usize, i: usize) -> String {
    format!("t{thread}-{i:05}")
}

#[test]
fn concurrent_writers_get_contiguous_sequence_numbers_and_survive_a_crash() {
    const PER_THREAD: usize = 250;
    let fs = Arc::new(MemFs::new());
    {
        let db = open_mem(&fs, Options::default());
        std::thread::scope(|s| {
            for t in 0..THREADS {
                let db = &db;
                s.spawn(move || {
                    for i in 0..PER_THREAD {
                        let mut b = WriteBatch::new();
                        // Two entries per batch, so groups must keep them together.
                        b.put(key(t, i), format!("{t}/{i}"));
                        b.put(format!("last-{t}"), i.to_string());
                        // Each thread ends with a Sync write, which makes
                        // all its earlier writes durable too.
                        let durability = if i % 3 == 0 && i + 1 < PER_THREAD {
                            Durability::Buffered
                        } else {
                            Durability::Sync
                        };
                        db.write_with(&b, durability).unwrap();
                    }
                });
            }
        });
        let total = (THREADS * PER_THREAD * 2) as u64;
        assert_eq!(db.inner.super_version().1.get(), total);

        // The records hold every entry exactly once, numbered without gaps.
        let records = wal_records(&fs);
        let mut next = 1;
        for r in &records {
            assert_eq!(r.sequence().get(), next);
            next += r.len() as u64;
        }
        assert_eq!(next, total + 1);
        fs.crash(CrashMode::DropUnsynced);
    }
    let db = open_mem(&fs, Options::default());
    for t in 0..THREADS {
        for i in 0..PER_THREAD {
            let got = db.get(key(t, i)).unwrap();
            assert_eq!(got, Some(format!("{t}/{i}").into_bytes()), "{}", key(t, i));
        }
        let last = db.get(format!("last-{t}")).unwrap();
        assert_eq!(last, Some((PER_THREAD - 1).to_string().into_bytes()));
    }
}

#[test]
fn a_crash_keeps_every_acknowledged_write_and_a_prefix_per_thread() {
    const MAX_PER_THREAD: usize = 2000;
    let fs = Arc::new(MemFs::new());
    let acked: Vec<AtomicUsize> = (0..THREADS).map(|_| AtomicUsize::new(0)).collect();
    {
        let opts = Options {
            // Small, so flushes run while writers queue.
            write_buffer_size: 8 * 1024,
            ..Options::default()
        };
        let db = open_mem(&fs, opts);
        let total = AtomicUsize::new(0);
        std::thread::scope(|s| {
            for (t, acked) in acked.iter().enumerate() {
                let (db, total) = (&db, &total);
                s.spawn(move || {
                    for i in 0..MAX_PER_THREAD {
                        if db.put(key(t, i), "v").is_err() {
                            break;
                        }
                        acked.store(i + 1, Ordering::SeqCst);
                        total.fetch_add(1, Ordering::SeqCst);
                    }
                });
            }
            wait_for("some writes", || total.load(Ordering::SeqCst) >= 2000);
            fs.crash(CrashMode::DropUnsynced);
        });
    }
    let db = open_mem(&fs, Options::default());
    for (t, acked) in acked.iter().enumerate() {
        let acked = acked.load(Ordering::SeqCst);
        let mut recovered = 0;
        while recovered < MAX_PER_THREAD && db.get(key(t, recovered)).unwrap().is_some() {
            recovered += 1;
        }
        for i in recovered..MAX_PER_THREAD {
            assert!(
                db.get(key(t, i)).unwrap().is_none(),
                "gap before {}",
                key(t, i)
            );
        }
        // At most the write in flight at the crash survives unacknowledged.
        assert!(
            (acked..=acked + 1).contains(&recovered),
            "thread {t}: acked {acked}, recovered {recovered}"
        );
    }
}
