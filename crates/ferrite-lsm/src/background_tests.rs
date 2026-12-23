//! Background flush and compaction: stalls, pending outputs, shutdown and
//! errors.
//!
//! [`TableGateFs`] holds a table file's sync (a flush) or first append (a
//! compaction) until the test releases it, so the tests can act while a
//! background job is part-way through.

use std::path::Path;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use ferrite_core::fs::{
    CrashMode, FileLock, FileSystem, MemFs, RandomAccessFile, SequentialFile, WritableFile,
};
use ferrite_core::{Error, Result};

use crate::filename::FileKind;
use crate::{Db, Durability, Options, WriteBatch};

const DIR: &str = "/db";
const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Default)]
struct GateState {
    /// The next table sync blocks until `release`.
    sync_armed: bool,
    /// The next table append blocks until `release`.
    append_armed: bool,
    blocked: bool,
    /// Table syncs fail, including one blocked when this was set.
    fail: bool,
    appends: usize,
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

    fn arm_sync(&self) {
        self.lock().sync_armed = true;
    }

    pub(crate) fn arm_append(&self) {
        self.lock().append_armed = true;
    }

    fn fail_from_now_on(&self) {
        self.lock().fail = true;
    }

    fn appends(&self) -> usize {
        self.lock().appends
    }

    pub(crate) fn wait_until_blocked(&self) {
        let st = self.lock();
        let (st, timeout) = self
            .changed
            .wait_timeout_while(st, TIMEOUT, |st| !st.blocked)
            .unwrap();
        assert!(!timeout.timed_out() && st.blocked, "no table write blocked");
    }

    pub(crate) fn release(&self) {
        self.lock().blocked = false;
        self.changed.notify_all();
    }

    fn block<'a>(&'a self, mut st: MutexGuard<'a, GateState>) -> MutexGuard<'a, GateState> {
        st.blocked = true;
        self.changed.notify_all();
        // Opens by itself eventually, so a failed assertion (which skips
        // `release`) cannot hang the test in `Db::drop`.
        let (mut st, _) = self
            .changed
            .wait_timeout_while(st, TIMEOUT, |st| st.blocked)
            .unwrap();
        st.blocked = false;
        st
    }

    fn on_append(&self) {
        let mut st = self.lock();
        st.appends += 1;
        if st.append_armed {
            st.append_armed = false;
            drop(self.block(st));
        }
    }

    fn on_sync(&self) -> Result<()> {
        let mut st = self.lock();
        if st.sync_armed {
            st.sync_armed = false;
            st = self.block(st);
        }
        if st.fail {
            return Err(Error::from(std::io::Error::other(
                "injected table sync error",
            )));
        }
        Ok(())
    }
}

/// A [`MemFs`] whose table files report to a [`Gate`].
#[derive(Debug)]
pub(crate) struct TableGateFs {
    inner: Arc<MemFs>,
    gate: Arc<Gate>,
}

#[derive(Debug)]
struct GatedTable {
    inner: Box<dyn WritableFile>,
    gate: Arc<Gate>,
}

impl WritableFile for GatedTable {
    fn append(&mut self, data: &[u8]) -> Result<()> {
        self.gate.on_append();
        self.inner.append(data)
    }
    fn flush(&mut self) -> Result<()> {
        self.inner.flush()
    }
    fn sync(&mut self) -> Result<()> {
        self.gate.on_sync()?;
        self.inner.sync()
    }
}

fn is_table(path: &Path) -> bool {
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    matches!(FileKind::parse(name), Some(FileKind::Table(_)))
}

impl FileSystem for TableGateFs {
    fn create_dir_all(&self, path: &Path) -> Result<()> {
        self.inner.create_dir_all(path)
    }
    fn create(&self, path: &Path) -> Result<Box<dyn WritableFile>> {
        let file = self.inner.create(path)?;
        if !is_table(path) {
            return Ok(file);
        }
        Ok(Box::new(GatedTable {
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

/// A gated file system over a fresh `MemFs`.
pub(crate) fn gated() -> (Arc<MemFs>, Arc<Gate>, Arc<TableGateFs>) {
    let mem = Arc::new(MemFs::new());
    let gate = Arc::new(Gate::default());
    let fs = Arc::new(TableGateFs {
        inner: Arc::clone(&mem),
        gate: Arc::clone(&gate),
    });
    (mem, gate, fs)
}

pub(crate) fn open(fs: &Arc<TableGateFs>, opts: Options) -> Db {
    Db::open_with_fs(Arc::clone(fs) as Arc<dyn FileSystem>, DIR, opts).unwrap()
}

pub(crate) fn small(max_write_buffer_number: usize) -> Options {
    Options {
        write_buffer_size: 1024,
        max_write_buffer_number,
        ..Options::default()
    }
}

pub(crate) fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < TIMEOUT, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn key(i: usize) -> String {
    format!("key{i:06}")
}

fn value(i: usize) -> String {
    format!("value-{i}-{}", "x".repeat(40))
}

/// Writes keys from `*next` on until `imms` immutable memtables exist.
fn write_until_imms(db: &Db, next: &mut usize, imms: usize) {
    while db.inner.imm_count() < imms {
        db.put(key(*next), value(*next)).unwrap();
        *next += 1;
        assert!(*next < 100_000, "the memtable never switched");
    }
}

fn check_keys(db: &Db, n: usize) {
    for i in 0..n {
        assert_eq!(
            db.get(key(i)).unwrap(),
            Some(value(i).into_bytes()),
            "{}",
            key(i)
        );
    }
}

fn table_names(fs: &MemFs) -> Vec<u64> {
    fs.list_dir(Path::new(DIR))
        .unwrap()
        .iter()
        .filter_map(|n| match FileKind::parse(n) {
            Some(FileKind::Table(t)) => Some(t),
            _ => None,
        })
        .collect()
}

#[test]
fn writers_stall_while_the_immutable_queue_is_full_and_resume() {
    let (_mem, gate, fs) = gated();
    let db = open(&fs, small(2));
    const N: usize = 300;
    gate.arm_sync();
    std::thread::scope(|s| {
        let writer = s.spawn(|| {
            for i in 0..N {
                db.put(key(i), value(i)).unwrap();
            }
        });
        // The first flush holds its table sync; the next switch must wait.
        gate.wait_until_blocked();
        wait_for("a writer to stall", || db.stats().stops > 0);
        assert!(!writer.is_finished(), "the writer went past a full queue");
        assert_eq!(db.inner.imm_count(), 1);
        // Reads do not wait for the stall.
        assert_eq!(db.get(key(0)).unwrap(), Some(value(0).into_bytes()));
        gate.release();
        writer.join().unwrap();
    });
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();
    assert_eq!(db.inner.imm_count(), 0);
    check_keys(&db, N);
}

#[test]
fn a_flush_output_survives_a_concurrent_cleanup() {
    let (mem, gate, fs) = gated();
    let db = open(&fs, small(2));
    let mut n = 0;
    gate.arm_sync();
    write_until_imms(&db, &mut n, 1);
    gate.wait_until_blocked();
    // The table is written but in no version yet.
    let before = table_names(&mem);
    assert_eq!(before.len(), 1);
    assert_eq!(db.num_table_files(), 0);
    db.inner.remove_obsolete_files().unwrap();
    assert_eq!(table_names(&mem), before, "cleanup deleted a pending table");
    gate.release();
    db.flush().unwrap();
    check_keys(&db, n);
    drop(db);
    check_keys(&open(&fs, small(2)), n);
}

#[test]
fn a_compaction_output_survives_a_concurrent_cleanup() {
    let (mem, gate, fs) = gated();
    let lazy = Options {
        level0_file_compaction_trigger: 1000,
        level0_slowdown_writes_trigger: usize::MAX,
        level0_stop_writes_trigger: usize::MAX,
        write_buffer_size: 64 << 10,
        ..small(2)
    };
    let mut n = 0;
    {
        let db = open(&fs, lazy.clone());
        for _ in 0..3 {
            for _ in 0..20 {
                db.put(key(n), value(n)).unwrap();
                n += 1;
            }
            db.flush().unwrap();
        }
        assert_eq!(db.level_file_counts()[0], 3);
    }
    // Reopened with a low trigger, the compaction thread starts at once.
    // The WAL is empty, so its first table append is a compaction output.
    gate.arm_append();
    let db = open(
        &fs,
        Options {
            level0_file_compaction_trigger: 2,
            ..lazy
        },
    );
    gate.wait_until_blocked();
    let before = table_names(&mem);
    assert_eq!(before.len(), 4, "three inputs and one output: {before:?}");
    db.inner.remove_obsolete_files().unwrap();
    assert_eq!(table_names(&mem), before, "cleanup deleted a pending table");
    gate.release();
    db.wait_for_compactions().unwrap();
    assert_eq!(db.level_file_counts()[0], 0);
    assert_eq!(table_names(&mem).len(), db.num_table_files());
    check_keys(&db, n);
}

#[test]
fn drop_while_a_flush_is_blocked_then_reopen() {
    let (mem, gate, fs) = gated();
    let db = open(&fs, small(2));
    let mut n = 0;
    gate.arm_sync();
    write_until_imms(&db, &mut n, 1);
    gate.wait_until_blocked();

    let inner = Arc::clone(&db.inner);
    let dropper = std::thread::spawn(move || drop(db));
    wait_for("shutdown to start", || inner.is_shutting_down());
    std::thread::sleep(Duration::from_millis(20));
    assert!(
        !dropper.is_finished(),
        "drop returned before the flush thread"
    );
    // Still locked: the threads have not been joined.
    assert!(matches!(
        Db::open_with_fs(Arc::clone(&fs) as Arc<dyn FileSystem>, DIR, small(2)),
        Err(Error::Locked(_))
    ));
    gate.release();
    dropper.join().unwrap();
    drop(inner);

    let db = open(&fs, small(2));
    check_keys(&db, n);
    db.put("after", "reopen").unwrap();
    drop(db);
    // Nothing is left behind but the live files.
    let db = Db::open_with_fs(mem as Arc<dyn FileSystem>, DIR, small(2)).unwrap();
    check_keys(&db, n);
}

/// Hazard: with several immutable memtables, flushing the oldest must record
/// the WAL of the next one as the log number. Recording the newest WAL would
/// make recovery skip the WALs of the memtables still waiting.
#[test]
fn three_immutables_replay_after_a_crash() {
    let (mem, gate, fs) = gated();
    let opts = Options {
        durability: Durability::Sync,
        ..small(4)
    };
    let db = open(&fs, opts.clone());
    let mut n = 0;
    gate.arm_sync();
    write_until_imms(&db, &mut n, 3);
    gate.wait_until_blocked();
    // Let the oldest flush finish and hold the next one.
    gate.arm_sync();
    gate.release();
    wait_for("the first flush", || db.inner.imm_count() == 2);
    gate.wait_until_blocked();
    assert_eq!(db.num_table_files(), 1);
    // A few more writes in the active memtable, then power fails.
    for _ in 0..3 {
        db.put(key(n), value(n)).unwrap();
        n += 1;
    }
    mem.crash(CrashMode::DropUnsynced);
    gate.release();
    drop(db);

    let db = open(&fs, opts);
    check_keys(&db, n);
}

#[test]
fn a_failed_table_write_wakes_stalled_writers_and_fails_later_writes() {
    let (_mem, gate, fs) = gated();
    let db = open(&fs, small(2));
    gate.arm_sync();
    std::thread::scope(|s| {
        let writer = s.spawn(|| -> Result<usize> {
            for i in 0..10_000 {
                db.put(key(i), value(i))?;
            }
            Ok(10_000)
        });
        gate.wait_until_blocked();
        wait_for("a writer to stall", || db.stats().stops > 0);
        gate.fail_from_now_on();
        gate.release();
        let e = writer.join().unwrap().unwrap_err();
        assert!(e.to_string().contains("injected"), "{e}");
    });
    for e in [
        db.put("later", "v").unwrap_err(),
        db.flush().unwrap_err(),
        db.wait_for_compactions().unwrap_err(),
    ] {
        assert!(e.to_string().contains("injected"), "{e}");
    }
    // Reads still work.
    assert_eq!(db.get(key(0)).unwrap(), Some(value(0).into_bytes()));
}

#[test]
fn shutdown_during_a_long_compaction_is_prompt() {
    let (mem, gate, fs) = gated();
    let lazy = Options {
        write_buffer_size: 4 << 20,
        level0_file_compaction_trigger: 1000,
        level0_slowdown_writes_trigger: usize::MAX,
        level0_stop_writes_trigger: usize::MAX,
        // One output file, so only the entry count stops the merge.
        target_file_size: 1 << 30,
        durability: Durability::None,
        ..Options::default()
    };
    const TABLES: usize = 6;
    const PER_TABLE: usize = 20_000;
    {
        let db = open(&fs, lazy.clone());
        for t in 0..TABLES {
            let mut b = WriteBatch::new();
            for i in 0..PER_TABLE {
                // Interleaved, so every table spans the whole key range.
                b.put(key(i * TABLES + t), [t as u8; 16]);
            }
            db.write(&b).unwrap();
            db.flush().unwrap();
        }
        assert_eq!(db.level_file_counts()[0], TABLES);
    }
    let inputs = table_names(&mem);

    gate.arm_append();
    let db = open(
        &fs,
        Options {
            level0_file_compaction_trigger: 2,
            ..lazy.clone()
        },
    );
    gate.wait_until_blocked();
    let inner = Arc::clone(&db.inner);
    let dropper = std::thread::spawn(move || drop(db));
    wait_for("shutdown to start", || inner.is_shutting_down());
    let appends = gate.appends();
    let released = Instant::now();
    gate.release();
    dropper.join().unwrap();
    let elapsed = released.elapsed();
    drop(inner);

    // A full merge appends a few thousand blocks; a cancelled one stops
    // within 4096 entries, a few dozen blocks.
    let after = gate.appends() - appends;
    assert!(after < 200, "{after} appends after shutdown began");
    assert!(elapsed < Duration::from_secs(10), "{elapsed:?}");
    assert_eq!(table_names(&mem), inputs, "partial outputs were removed");
    let db = open(&fs, lazy);
    assert_eq!(db.level_file_counts()[0], TABLES, "nothing was applied");
    for i in (0..TABLES * PER_TABLE).step_by(997) {
        assert_eq!(db.get(key(i)).unwrap(), Some(vec![(i % TABLES) as u8; 16]));
    }
}

pub(crate) fn triggers(compact: usize, slowdown: usize, stop: usize) -> Options {
    Options {
        level0_file_compaction_trigger: compact,
        level0_slowdown_writes_trigger: slowdown,
        level0_stop_writes_trigger: stop,
        ..small(2)
    }
}

/// Keeps compactions paused until dropped. Dropped by a failing assertion
/// too, so a writer blocked in a `thread::scope` cannot hang the test.
pub(crate) struct Paused<'a>(&'a Db);

impl<'a> Paused<'a> {
    pub(crate) fn new(db: &'a Db) -> Self {
        db.inner.pause_compactions(true);
        Paused(db)
    }
}

impl Drop for Paused<'_> {
    fn drop(&mut self) {
        self.0.inner.pause_compactions(false);
    }
}

/// Makes `files` L0 files, one key each, without filling a memtable.
fn add_level0_files(db: &Db, next: &mut usize, files: usize) {
    for _ in 0..files {
        db.put(key(*next), value(*next)).unwrap();
        *next += 1;
        db.flush().unwrap();
    }
}

fn stop_then_resume(opts: Options) -> Db {
    let stop = opts.level0_stop_writes_trigger;
    let (_mem, _gate, fs) = gated();
    let db = open(&fs, opts);
    let paused = Paused::new(&db);
    let mut n = 0;
    add_level0_files(&db, &mut n, stop);
    assert_eq!(db.level_file_counts()[0], stop);
    // At the stop trigger, but the memtable has room: no waiting.
    db.put(key(n), value(n)).unwrap();
    n += 1;
    assert_eq!(db.stats().stops, 0);
    let end = n + 300;
    std::thread::scope(|s| {
        let paused = paused;
        let db = &db;
        let writer = s.spawn(move || {
            for i in n..end {
                db.put(key(i), value(i)).unwrap();
            }
        });
        wait_for("a writer to stop", || db.stats().stops > 0);
        std::thread::sleep(Duration::from_millis(20));
        assert!(!writer.is_finished(), "the writer went past the stop");
        // It is L0 that stops it: no memtable is waiting to be flushed.
        assert_eq!(db.inner.imm_count(), 0);
        assert_eq!(db.level_file_counts()[0], stop);
        assert_eq!(db.get(key(0)).unwrap(), Some(value(0).into_bytes()));
        drop(paused);
        wait_for("the writer to resume", || writer.is_finished());
        writer.join().unwrap();
    });
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();
    check_keys(&db, end);
    assert!(db.stats().stall_micros > 0);
    db
}

#[test]
fn writers_stop_at_the_level0_trigger_and_resume_after_compaction() {
    stop_then_resume(triggers(2, 3, 4));
}

/// The compaction that releases the writer only moves a file down.
#[test]
fn a_trivial_move_releases_a_stopped_writer() {
    let db = stop_then_resume(triggers(1, 1, 1));
    assert!(db.stats().levels[1].trivial_moves > 0);
}

/// Writes `count` puts of `size`-byte values from key `*next` on and
/// returns the delay they were made to sleep.
fn put_values(db: &Db, next: &mut usize, count: usize, size: usize) -> Duration {
    let before = db.stats().delay_micros;
    for _ in 0..count {
        db.put(key(*next), vec![b'v'; size]).unwrap();
        *next += 1;
    }
    Duration::from_micros(db.stats().delay_micros - before)
}

/// Below the slowdown trigger nothing is charged; at it and above, write
/// groups sleep in proportion to their bytes, more with each L0 file, and
/// still make progress. (Replaces the test of the fixed 1 ms slowdown,
/// which slept once per group whatever its size.)
#[test]
fn writes_under_pressure_sleep_in_proportion_to_their_bytes() {
    const KIB: u64 = 1024;
    let (_mem, _gate, fs) = gated();
    let opts = Options {
        write_buffer_size: 1 << 20,
        // 2 MiB/s at no pressure; with these triggers, a third of the way
        // per L0 file from 3 to 5.
        delayed_write_rate: 2 * 1024 * KIB,
        ..triggers(2, 3, 5)
    };
    let db = open(&fs, opts.clone());
    let paused = Paused::new(&db);
    let mut n = 0;
    // Flushes are never slowed, and neither is anything below the trigger.
    add_level0_files(&db, &mut n, 2);
    let none = put_values(&db, &mut n, 8, 8 * KIB as usize);
    let stats = db.stats();
    assert_eq!(none, Duration::ZERO);
    assert_eq!(
        (stats.delayed_groups, stats.slowdowns, stats.stall_micros),
        (0, 0, 0)
    );

    // 32 KiB at each of 3, 4 and 5 L0 files (the last at the stop trigger,
    // where writes that fit in the memtable still go ahead).
    let mut last = Duration::ZERO;
    for files in 3..=5 {
        add_level0_files(&db, &mut n, 1);
        assert_eq!(db.level_file_counts()[0], files);
        let groups = db.stats().delayed_groups;
        let slept = put_values(&db, &mut n, 4, 8 * KIB as usize);
        assert_eq!(db.stats().delayed_groups - groups, 4);
        let p = crate::write_delay::pressure(files, 0, &opts);
        let rate = crate::write_delay::write_rate(p, &opts);
        let owed = Duration::from_secs_f64((32 * KIB) as f64 / rate);
        // Debt below the 2 ms floor may still be owed, and the previous
        // step's oversleep credited (up to a 15.6 ms timer tick).
        let slack = crate::write_delay::SLEEP_FLOOR + Duration::from_millis(20);
        assert!(slept + slack >= owed, "{files} files: {slept:?} < {owed:?}");
        assert!(slept > last, "{files} files: {slept:?} after {last:?}");
        last = slept;
    }
    let stats = db.stats();
    assert!(stats.slowdowns > 0 && stats.slowdowns <= stats.delayed_groups);
    assert!(stats.delay_micros <= stats.stall_micros);
    assert_eq!(stats.stops, 0);

    // A small write at full pressure pays far less than a large one: 100
    // bytes owe ~0.8 ms, below the floor, so they need not sleep at all.
    let small = put_values(&db, &mut n, 1, 100);
    assert!(small < last / 4, "{small:?}");
    db.flush().unwrap();
    drop(paused);
    db.wait_for_compactions().unwrap();
    assert_eq!(db.get(key(n - 1)).unwrap(), Some(vec![b'v'; 100]));
}

#[test]
fn flush_does_not_wait_for_the_level0_stop() {
    let (_mem, _gate, fs) = gated();
    let db = open(&fs, triggers(2, 3, 4));
    let paused = Paused::new(&db);
    std::thread::scope(|s| {
        let paused = paused;
        let db = &db;
        let flusher = s.spawn(move || {
            let mut n = 0;
            add_level0_files(db, &mut n, 7);
        });
        wait_for("flushes past the stop trigger", || flusher.is_finished());
        assert_eq!(db.level_file_counts()[0], 7);
        drop(paused);
        flusher.join().unwrap();
    });
    db.wait_for_compactions().unwrap();
    check_keys(&db, 7);
}

#[test]
fn a_background_error_wakes_a_writer_stopped_on_level0() {
    let (_mem, _gate, fs) = gated();
    let db = open(&fs, triggers(2, 3, 4));
    let paused = Paused::new(&db);
    let mut n = 0;
    add_level0_files(&db, &mut n, 4);
    std::thread::scope(|s| {
        // Held to the end: only the error may wake the writer.
        let _paused = paused;
        let db = &db;
        let writer = s.spawn(move || -> Result<()> {
            for i in n..n + 10_000 {
                db.put(key(i), value(i))?;
            }
            Ok(())
        });
        wait_for("a writer to stop", || db.stats().stops > 0);
        assert_eq!(db.inner.imm_count(), 0);
        assert!(!writer.is_finished());
        db.inner
            .inject_bg_error(Error::from(std::io::Error::other("injected error")));
        wait_for("the writer to fail", || writer.is_finished());
        let e = writer.join().unwrap().unwrap_err();
        assert!(e.to_string().contains("injected"), "{e}");
    });
}

#[test]
fn drop_with_compactions_paused_at_the_stop_trigger_does_not_hang() {
    let (_mem, _gate, fs) = gated();
    let db = open(&fs, triggers(2, 3, 4));
    db.inner.pause_compactions(true);
    let mut n = 0;
    add_level0_files(&db, &mut n, 4);
    let dropper = std::thread::spawn(move || drop(db));
    wait_for("drop to return", || dropper.is_finished());
    dropper.join().unwrap();
}

#[test]
fn level0_triggers_are_validated_at_open() {
    let (mem, _gate, fs) = gated();
    for (compact, slowdown, stop) in [(4, 3, 12), (4, 8, 7), (13, 8, 12), (0, 0, 0)] {
        let opened = Db::open_with_fs(
            Arc::clone(&fs) as Arc<dyn FileSystem>,
            DIR,
            triggers(compact, slowdown, stop),
        );
        assert!(
            matches!(opened, Err(Error::InvalidArgument(_))),
            "{compact} {slowdown} {stop}: {opened:?}"
        );
        assert!(!mem.exists(Path::new(DIR)), "rejected before touching disk");
    }
    drop(open(&fs, triggers(4, 4, 4)));
    drop(open(&fs, triggers(1000, usize::MAX, usize::MAX)));
}
