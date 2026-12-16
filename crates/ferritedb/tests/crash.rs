//! Power failure at every sync point.
//!
//! [`FaultFs`] lets a fixed number of syncs through and then "loses power":
//! that sync and every later mutation fails. `MemFs::crash` then discards
//! whatever was not durable, and the database is reopened.
//!
//! The recovered state must equal the state after some prefix of the writes
//! (so batches are atomic and order is preserved), and that prefix must
//! include every write acknowledged as durable.
//!
//! Flushes and compactions run on background threads, so their syncs
//! interleave with the WAL syncs differently from run to run: a sync point
//! may fall in a different operation each time, and `total_syncs` is an
//! estimate (points past the end of a run just complete it). The check
//! itself is exact for every run.

mod common;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::{DIR, Model, contents, open, small_options};
use ferrite_core::fs::{FileLock, RandomAccessFile, SequentialFile, WritableFile};
use ferritedb::{CrashMode, Db, Durability, Error, FileSystem, MemFs, Result, WriteBatch};

#[derive(Debug)]
struct Power {
    syncs_left: AtomicUsize,
    syncs_seen: AtomicUsize,
}

impl Power {
    fn check(&self) -> Result<()> {
        if self.syncs_left.load(Ordering::SeqCst) == 0 {
            return Err(Error::from(std::io::Error::other("power lost")));
        }
        Ok(())
    }

    /// Accounts for one sync; fails if the power budget is used up.
    fn sync(&self) -> Result<()> {
        self.check()?;
        // The sync that takes the last unit of budget is the one that fails.
        if self.syncs_left.fetch_sub(1, Ordering::SeqCst) == 1 {
            return self.check();
        }
        self.syncs_seen.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[derive(Debug)]
struct FaultFs {
    inner: Arc<MemFs>,
    power: Arc<Power>,
}

impl FaultFs {
    fn new(inner: &Arc<MemFs>, successful_syncs: usize) -> Arc<FaultFs> {
        Arc::new(FaultFs {
            inner: inner.clone(),
            power: Arc::new(Power {
                syncs_left: AtomicUsize::new(successful_syncs.saturating_add(1)),
                syncs_seen: AtomicUsize::new(0),
            }),
        })
    }
}

#[derive(Debug)]
struct FaultFile {
    inner: Box<dyn WritableFile>,
    power: Arc<Power>,
}

impl WritableFile for FaultFile {
    fn append(&mut self, data: &[u8]) -> Result<()> {
        self.power.check()?;
        self.inner.append(data)
    }
    fn flush(&mut self) -> Result<()> {
        self.power.check()?;
        self.inner.flush()
    }
    fn sync(&mut self) -> Result<()> {
        self.power.sync()?;
        self.inner.sync()
    }
}

impl FileSystem for FaultFs {
    fn create_dir_all(&self, path: &Path) -> Result<()> {
        self.power.check()?;
        self.inner.create_dir_all(path)
    }
    fn create(&self, path: &Path) -> Result<Box<dyn WritableFile>> {
        self.power.check()?;
        Ok(Box::new(FaultFile {
            inner: self.inner.create(path)?,
            power: self.power.clone(),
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
        self.power.check()?;
        self.inner.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> Result<()> {
        self.power.check()?;
        self.inner.remove_file(path)
    }
    fn sync_dir(&self, path: &Path) -> Result<()> {
        self.power.sync()?;
        self.inner.sync_dir(path)
    }
    fn lock_file(&self, path: &Path) -> Result<FileLock> {
        self.inner.lock_file(path)
    }
}

const STEPS: usize = 60;

/// The batch written at step `i`: two keys that must appear together, plus
/// an occasional delete of an older one.
fn batch(i: usize) -> WriteBatch {
    let mut b = WriteBatch::new();
    b.put(format!("a{i:03}"), format!("first-{i}"));
    b.put(format!("shared{}", i % 7), format!("step-{i}"));
    if i % 5 == 4 {
        b.delete(format!("a{:03}", i - 3));
    }
    b
}

fn apply(model: &mut Model, b: &WriteBatch) {
    for entry in b.iter() {
        match entry {
            ferritedb::BatchEntry::Put { key, value } => {
                model.insert(key.to_vec(), value.to_vec());
            }
            ferritedb::BatchEntry::Delete { key } => {
                model.remove(key);
            }
        }
    }
}

/// `states()[k]` is the contents after the first `k` batches.
fn states() -> Vec<Model> {
    let mut model = Model::new();
    let mut all = vec![model.clone()];
    for i in 0..STEPS {
        apply(&mut model, &batch(i));
        all.push(model.clone());
    }
    all
}

struct Progress {
    /// Writes that must survive.
    durable: usize,
    /// Writes that were started, and so may survive.
    attempted: usize,
}

/// Writes batches until one fails, mixing synced and buffered writes.
fn run_workload(fs: Arc<FaultFs>) -> Progress {
    let mut p = Progress {
        durable: 0,
        attempted: 0,
    };
    let Ok(db) = Db::open_with_fs(fs as Arc<dyn FileSystem>, DIR, small_options(512)) else {
        return p;
    };
    for i in 0..STEPS {
        let durability = if i % 3 == 0 {
            Durability::Buffered
        } else {
            Durability::Sync
        };
        p.attempted = i + 1;
        if db.write_with(&batch(i), durability).is_err() {
            break;
        }
        if durability == Durability::Sync {
            p.durable = i + 1;
        }
    }
    p
}

/// Total number of syncs the workload performs when nothing fails.
fn total_syncs() -> usize {
    let fs = FaultFs::new(&Arc::new(MemFs::new()), usize::MAX);
    let power = fs.power.clone();
    assert_eq!(run_workload(fs).durable, STEPS);
    power.syncs_seen.load(Ordering::SeqCst)
}

fn check_recovery(mem: &Arc<MemFs>, states: &[Model], p: &Progress, context: &str) {
    let db =
        open(mem, small_options(512)).unwrap_or_else(|e| panic!("{context}: reopen failed: {e}"));
    let got = contents(&db).unwrap_or_else(|e| panic!("{context}: scan failed: {e}"));
    assert!(
        states[p.durable..=p.attempted].contains(&got),
        "{context}: recovered state is not a write prefix in {}..={}: {got:?}",
        p.durable,
        p.attempted
    );
    // The database must still accept writes.
    db.put("after", "crash").unwrap();
    assert_eq!(db.get("after").unwrap().as_deref(), Some(&b"crash"[..]));
}

fn modes(seed: usize) -> [CrashMode; 3] {
    [
        CrashMode::DropUnsynced,
        CrashMode::TornTail { seed: seed as u64 },
        CrashMode::TornTail {
            seed: seed as u64 ^ 0x5eed,
        },
    ]
}

#[test]
fn crash_at_every_sync_point() {
    let states = states();
    let total = total_syncs();
    assert!(total > STEPS, "workload should flush, got {total} syncs");
    for point in 0..=total {
        for mode in modes(point) {
            let mem = Arc::new(MemFs::new());
            let p = run_workload(FaultFs::new(&mem, point));
            mem.crash(mode);
            check_recovery(&mem, &states, &p, &format!("sync {point}, {mode:?}"));
        }
    }
}

#[test]
fn crash_again_during_recovery() {
    let states = states();
    let total = total_syncs();
    for point in (0..=total).step_by(3) {
        // Recovery itself syncs a handful of times; interrupt each of them.
        for recovery_point in 0..8 {
            for mode in modes(point * 31 + recovery_point) {
                let mem = Arc::new(MemFs::new());
                let p = run_workload(FaultFs::new(&mem, point));
                mem.crash(mode);
                let fs = FaultFs::new(&mem, recovery_point);
                drop(Db::open_with_fs(
                    fs as Arc<dyn FileSystem>,
                    DIR,
                    small_options(512),
                ));
                mem.crash(mode);
                let context = format!("sync {point}, recovery sync {recovery_point}, {mode:?}");
                check_recovery(&mem, &states, &p, &context);
            }
        }
    }
}
