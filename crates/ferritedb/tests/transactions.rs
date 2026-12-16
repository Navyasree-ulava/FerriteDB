//! Transactions under concurrency, through the public API only.
//!
//! * Bank: threads move money between accounts in transactions, retrying
//!   on conflict, while readers sum every account from one snapshot (by
//!   point reads and by a scan, through a `Snapshot` and through a
//!   `Transaction`). The total never changes: not for any reader, not at
//!   the end, not after reopening.
//! * Counter: threads increment one key in transactions without retrying;
//!   the final value is the number of commits that succeeded.
//! * Crash: power is cut in the middle of the bank workload on `MemFs`
//!   (every later mutation fails, then `MemFs::crash` drops what was not
//!   synced); after reopening, the total is intact.
//!
//! Both workloads run on `MemFs` and on `StdFs` in a temporary directory,
//! with a tiny write buffer so that flushes and compactions run throughout.
//!
//! Environment variables: `FERRITE_STRESS_SEED`, `FERRITE_STRESS_OPS`
//! (transactions per thread) and `FERRITE_STRESS_THREADS`. See
//! `docs/TESTING.md`.

mod common;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use common::{DIR, small_options};
use ferrite_core::fs::{FileLock, RandomAccessFile, SequentialFile, WritableFile};
use ferritedb::{CrashMode, Db, Durability, Error, FileSystem, MemFs, Result, StdFs, Transaction};

const ACCOUNTS: usize = 16;
const INITIAL: u64 = 1_000;
const TOTAL: u64 = ACCOUNTS as u64 * INITIAL;
const READERS: usize = 2;
const COUNTER: &str = "counter";

type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

struct Rng(u64);

impl Rng {
    /// splitmix64.
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

struct Cfg {
    seed: u64,
    ops: usize,
    threads: usize,
}

impl Cfg {
    fn rng(&self, salt: usize) -> Rng {
        Rng(self.seed ^ (salt as u64 + 1).wrapping_mul(0xD6E8_FEB8_6659_FD93))
    }
}

fn env_u64(name: &str) -> Option<u64> {
    let v = std::env::var(name).ok()?;
    let v = v.trim();
    let parsed = match v.strip_prefix("0x") {
        Some(hex) => u64::from_str_radix(hex, 16),
        None => v.parse(),
    };
    Some(parsed.unwrap_or_else(|_| panic!("{name}={v:?} is not a number")))
}

fn cfg(default_ops: usize) -> Cfg {
    let seed = env_u64("FERRITE_STRESS_SEED").unwrap_or_else(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(1, |d| d.as_nanos() as u64)
    });
    Cfg {
        seed,
        ops: env_u64("FERRITE_STRESS_OPS").map_or(default_ops, |n| n as usize),
        threads: env_u64("FERRITE_STRESS_THREADS").unwrap_or(4).max(1) as usize,
    }
}

/// Prints how to reproduce a failure if the test panics.
struct SeedGuard<'a>(&'a Cfg, &'static str);

impl Drop for SeedGuard<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "{} failed; reproduce with FERRITE_STRESS_SEED={} FERRITE_STRESS_OPS={} FERRITE_STRESS_THREADS={}",
                self.1, self.0.seed, self.0.ops, self.0.threads
            );
        }
    }
}

/// Where a database lives, so that it can be reopened.
enum Store {
    Mem(Arc<MemFs>),
    Std(tempfile::TempDir),
}

impl Store {
    fn mem() -> Store {
        Store::Mem(Arc::new(MemFs::new()))
    }
    fn std() -> Store {
        Store::Std(tempfile::tempdir().unwrap())
    }
    fn open(&self) -> Db {
        let opts = small_options(1024);
        match self {
            Store::Mem(fs) => Db::open_with_fs(fs.clone() as Arc<dyn FileSystem>, DIR, opts),
            Store::Std(dir) => Db::open_with_fs(Arc::new(StdFs), dir.path(), opts),
        }
        .unwrap()
    }
}

/// Never `Durability::None`: a transaction that read an unlogged write and
/// committed a logged one would not survive a reopen consistently.
fn durability(rng: &mut Rng) -> Durability {
    if rng.below(4) == 0 {
        Durability::Sync
    } else {
        Durability::Buffered
    }
}

// ---------------------------------------------------------------------------
// Bank
// ---------------------------------------------------------------------------

fn account(i: usize) -> String {
    format!("acct{i:02}")
}

fn decode(v: &[u8]) -> u64 {
    u64::from_le_bytes(v.try_into().expect("balances are 8 bytes"))
}

fn create_accounts(db: &Db) {
    let mut txn = db.transaction();
    for i in 0..ACCOUNTS {
        txn.put(account(i), INITIAL.to_le_bytes());
    }
    txn.commit_with(Durability::Sync).unwrap();
}

fn balance(txn: &mut Transaction<'_>, i: usize, for_update: bool) -> Result<u64> {
    let v = if for_update {
        txn.get_for_update(account(i))?
    } else {
        txn.get(account(i))?
    };
    Ok(decode(&v.expect("accounts are never deleted")))
}

#[derive(Default)]
struct BankCounts {
    transfers: AtomicUsize,
    conflicts: AtomicUsize,
    reads: AtomicUsize,
}

/// Moves a random amount between two random accounts, retrying on
/// conflict. Returns the first error that is not a conflict.
fn transfer(db: &Db, rng: &mut Rng, counts: &BankCounts) -> Result<()> {
    let from = rng.below(ACCOUNTS);
    let to = (from + 1 + rng.below(ACCOUNTS - 1)) % ACCOUNTS;
    let amount = 1 + rng.below(100) as u64;
    let for_update = rng.below(2) == 0;
    let durability = durability(rng);
    loop {
        let mut txn = db.transaction();
        let a = balance(&mut txn, from, for_update)?;
        let b = balance(&mut txn, to, for_update)?;
        if a < amount {
            return Ok(()); // insufficient funds: roll back
        }
        txn.put(account(from), (a - amount).to_le_bytes());
        txn.put(account(to), (b + amount).to_le_bytes());
        match txn.commit_with(durability) {
            Err(Error::Conflict) => {
                counts.conflicts.fetch_add(1, Ordering::Relaxed);
            }
            Ok(()) => {
                counts.transfers.fetch_add(1, Ordering::Relaxed);
                return Ok(());
            }
            Err(e) => return Err(e),
        }
    }
}

/// Sums every account as of one snapshot, by point reads and by a scan;
/// through a `Snapshot` or a read-only `Transaction`.
fn audit(db: &Db, through_txn: bool) -> Result<()> {
    let (by_get, scanned): (u64, Pairs) = if through_txn {
        let txn = db.transaction();
        let mut sum = 0;
        for i in 0..ACCOUNTS {
            sum += decode(&txn.get(account(i))?.expect("accounts exist"));
        }
        (sum, txn.scan("acct".."acct~")?.collect::<Result<_>>()?)
    } else {
        let snap = db.snapshot();
        let mut sum = 0;
        for i in 0..ACCOUNTS {
            sum += decode(&snap.get(account(i))?.expect("accounts exist"));
        }
        (sum, snap.scan("acct".."acct~")?.collect::<Result<_>>()?)
    };
    let by_scan: u64 = scanned.iter().map(|(_, v)| decode(v)).sum();
    assert_eq!(by_get, TOTAL, "a snapshot's point reads sum to {by_get}");
    assert_eq!(scanned.len(), ACCOUNTS, "a snapshot scan saw {scanned:?}");
    assert_eq!(by_scan, TOTAL, "a snapshot's scan sums to {by_scan}");
    Ok(())
}

fn assert_total(db: &Db, context: &str) {
    let all: Pairs = db
        .scan::<&[u8]>(..)
        .unwrap()
        .collect::<Result<_>>()
        .unwrap();
    let sum: u64 = all.iter().map(|(_, v)| decode(v)).sum();
    assert_eq!(all.len(), ACCOUNTS, "{context}: {all:?}");
    assert_eq!(sum, TOTAL, "{context}: the accounts sum to {sum}");
}

/// Runs transfers and audits until every thread has done `cfg.ops`
/// transfers, or until `stop` is set. Errors are fatal unless `stop` is
/// set (the power was cut).
fn bank_workload(db: &Db, cfg: &Cfg, counts: &BankCounts, stop: &AtomicBool) {
    let done = AtomicBool::new(false);
    std::thread::scope(|s| {
        let readers: Vec<_> = (0..READERS)
            .map(|r| {
                let done = &done;
                s.spawn(move || {
                    let mut n = 0;
                    while !done.load(Ordering::SeqCst) {
                        if let Err(e) = audit(db, (n + r) % 2 == 0) {
                            assert!(stop.load(Ordering::SeqCst), "audit failed: {e}");
                            return;
                        }
                        counts.reads.fetch_add(1, Ordering::Relaxed);
                        n += 1;
                    }
                })
            })
            .collect();
        let writers: Vec<_> = (0..cfg.threads)
            .map(|t| {
                s.spawn(move || {
                    let mut rng = cfg.rng(t);
                    for _ in 0..cfg.ops {
                        if let Err(e) = transfer(db, &mut rng, counts) {
                            assert!(stop.load(Ordering::SeqCst), "transfer failed: {e}");
                            return;
                        }
                    }
                })
            })
            .collect();
        for w in writers {
            w.join().expect("a transfer thread panicked");
        }
        done.store(true, Ordering::SeqCst);
        for r in readers {
            r.join().expect("a reader panicked");
        }
    });
}

fn bank(store: Store, name: &'static str) {
    let cfg = cfg(500);
    let _guard = SeedGuard(&cfg, name);
    let counts = BankCounts::default();
    {
        let db = store.open();
        create_accounts(&db);
        bank_workload(&db, &cfg, &counts, &AtomicBool::new(false));
        assert_total(&db, "after the workload");
    }
    assert_total(&store.open(), "after reopening");
    let transfers = counts.transfers.load(Ordering::Relaxed);
    eprintln!(
        "{name}: seed {}, {transfers} transfers, {} conflicts, {} audits",
        cfg.seed,
        counts.conflicts.load(Ordering::Relaxed),
        counts.reads.load(Ordering::Relaxed),
    );
    assert!(transfers > 0);
}

#[test]
fn bank_on_memfs() {
    bank(Store::mem(), "bank_on_memfs");
}

#[test]
fn bank_on_stdfs() {
    bank(Store::std(), "bank_on_stdfs");
}

// ---------------------------------------------------------------------------
// Counter
// ---------------------------------------------------------------------------

fn counter(store: Store, name: &'static str) {
    let cfg = cfg(500);
    let _guard = SeedGuard(&cfg, name);
    let committed = AtomicU64::new(0);
    let conflicts = AtomicU64::new(0);
    {
        let db = store.open();
        std::thread::scope(|s| {
            for t in 0..cfg.threads {
                let (db, cfg, committed, conflicts) = (&db, &cfg, &committed, &conflicts);
                s.spawn(move || {
                    let mut rng = cfg.rng(t);
                    for _ in 0..cfg.ops {
                        let mut txn = db.transaction();
                        let v = if rng.below(2) == 0 {
                            txn.get_for_update(COUNTER)
                        } else {
                            txn.get(COUNTER)
                        }
                        .unwrap()
                        .map_or(0, |v| decode(&v));
                        txn.put(COUNTER, (v + 1).to_le_bytes());
                        // Some unrelated churn, so the counter's versions
                        // move through flushes and compactions.
                        txn.put(format!("pad{:03}", rng.below(200)), [0u8; 16]);
                        match txn.commit_with(durability(&mut rng)) {
                            Ok(()) => committed.fetch_add(1, Ordering::Relaxed),
                            Err(Error::Conflict) => conflicts.fetch_add(1, Ordering::Relaxed),
                            Err(e) => panic!("commit failed: {e}"),
                        };
                    }
                });
            }
        });
        let value = db.get(COUNTER).unwrap().map_or(0, |v| decode(&v));
        assert_eq!(value, committed.load(Ordering::Relaxed));
    }
    let value = store.open().get(COUNTER).unwrap().map_or(0, |v| decode(&v));
    assert_eq!(value, committed.load(Ordering::Relaxed), "after reopening");
    eprintln!(
        "{name}: seed {}, {value} increments, {} conflicts",
        cfg.seed,
        conflicts.load(Ordering::Relaxed)
    );
    if cfg.threads > 1 && cfg.ops >= 50 {
        assert!(conflicts.load(Ordering::Relaxed) > 0, "nothing conflicted");
    }
}

#[test]
fn counter_on_memfs() {
    counter(Store::mem(), "counter_on_memfs");
}

#[test]
fn counter_on_stdfs() {
    counter(Store::std(), "counter_on_stdfs");
}

// ---------------------------------------------------------------------------
// Crash in the middle of the bank workload
// ---------------------------------------------------------------------------

/// A `MemFs` whose power can be cut: from then on every mutation fails.
#[derive(Debug)]
struct CutFs {
    inner: Arc<MemFs>,
    cut: Arc<AtomicBool>,
}

fn power(cut: &AtomicBool) -> Result<()> {
    if cut.load(Ordering::SeqCst) {
        return Err(Error::from(std::io::Error::other("power lost")));
    }
    Ok(())
}

#[derive(Debug)]
struct CutFile {
    inner: Box<dyn WritableFile>,
    cut: Arc<AtomicBool>,
}

impl WritableFile for CutFile {
    fn append(&mut self, data: &[u8]) -> Result<()> {
        power(&self.cut)?;
        self.inner.append(data)
    }
    fn flush(&mut self) -> Result<()> {
        power(&self.cut)?;
        self.inner.flush()
    }
    fn sync(&mut self) -> Result<()> {
        power(&self.cut)?;
        self.inner.sync()
    }
}

impl FileSystem for CutFs {
    fn create_dir_all(&self, path: &Path) -> Result<()> {
        power(&self.cut)?;
        self.inner.create_dir_all(path)
    }
    fn create(&self, path: &Path) -> Result<Box<dyn WritableFile>> {
        power(&self.cut)?;
        Ok(Box::new(CutFile {
            inner: self.inner.create(path)?,
            cut: self.cut.clone(),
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
        power(&self.cut)?;
        self.inner.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> Result<()> {
        power(&self.cut)?;
        self.inner.remove_file(path)
    }
    fn sync_dir(&self, path: &Path) -> Result<()> {
        power(&self.cut)?;
        self.inner.sync_dir(path)
    }
    fn lock_file(&self, path: &Path) -> Result<FileLock> {
        self.inner.lock_file(path)
    }
}

fn crash_during_bank(mode: CrashMode, cfg: &Cfg) {
    let mem = Arc::new(MemFs::new());
    let cut = Arc::new(AtomicBool::new(false));
    let fs = Arc::new(CutFs {
        inner: mem.clone(),
        cut: cut.clone(),
    });
    let counts = BankCounts::default();
    {
        let db = Db::open_with_fs(fs as Arc<dyn FileSystem>, DIR, small_options(1024)).unwrap();
        create_accounts(&db);
        // Cut the power once about half the transfers are done.
        let target = cfg.threads * cfg.ops / 2;
        let finished = AtomicBool::new(false);
        std::thread::scope(|s| {
            s.spawn(|| {
                while counts.transfers.load(Ordering::Relaxed) < target
                    && !finished.load(Ordering::SeqCst)
                {
                    std::thread::yield_now();
                }
                cut.store(true, Ordering::SeqCst);
            });
            bank_workload(&db, cfg, &counts, &cut);
            finished.store(true, Ordering::SeqCst);
        });
    }
    eprintln!(
        "{mode:?}: power cut after {} transfers ({} conflicts)",
        counts.transfers.load(Ordering::Relaxed),
        counts.conflicts.load(Ordering::Relaxed)
    );
    mem.crash(mode);
    let db = Db::open_with_fs(mem as Arc<dyn FileSystem>, DIR, small_options(1024))
        .unwrap_or_else(|e| panic!("{mode:?}: reopen failed: {e}"));
    assert_total(&db, &format!("after a crash ({mode:?})"));
}

#[test]
fn crash_in_the_middle_of_the_bank() {
    let cfg = cfg(200);
    let _guard = SeedGuard(&cfg, "crash_in_the_middle_of_the_bank");
    for i in 0..4 {
        let mode = match i {
            0 => CrashMode::DropUnsynced,
            _ => CrashMode::TornTail { seed: cfg.seed ^ i },
        };
        crash_during_bank(mode, &cfg);
    }
}
