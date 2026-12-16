//! Snapshot isolation under concurrency, checked against the commit order.
//!
//! Threads run random transactions (point reads, some with
//! `get_for_update`, an occasional scan, and puts or deletes of unique
//! values) mixed with plain writes and snapshot scans, on a database with
//! tiny buffers so that flushes and compactions run all the time. Each
//! write is tagged through the test-only `COMMIT_TAG`, and the write queue
//! records every group member's outcome in `commit_log` ([`CommitRecord`]):
//! accepted or rejected, the sequence number of the newest write ordered
//! before it (its *point*) and how many entries it wrote. From the tags and
//! the batches the threads logged, the checker rebuilds every committed
//! write with its sequence number and checks:
//!
//! * the sequence numbers are exactly `1..=n`, each committed write has a
//!   record, each record a write, and the outcome the caller got matches;
//! * (a) every read returns the transaction's own write if it has one,
//!   otherwise the newest committed write at or below its snapshot;
//! * (b) first committer wins: no committed transaction checks (writes or
//!   read for update) a key that was written in `(snapshot, point]`;
//! * (c) no false conflicts: every rejected transaction checks such a key.
//!   Deletes count as writes, and so do earlier members of the same group,
//!   whose entries lie between the last published number and the point;
//! * (d) every scan equals the model at its snapshot, with the
//!   transaction's own writes in range applied on top.
//!
//! Negative controls feed the checker hand-made histories breaking each
//! rule, and run one real group with the `skip_same_group_check` hook,
//! which (b) must report.
//!
//! Environment variables: `FERRITE_STRESS_SEED`, `FERRITE_STRESS_OPS`
//! (operations per thread) and `FERRITE_STRESS_THREADS`, as in
//! `crates/ferritedb/tests/concurrency.rs`. See `docs/TESTING.md`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{SystemTime, UNIX_EPOCH};

use ferrite_core::fs::MemFs;

use crate::db::{COMMIT_TAG, CommitRecord};
use crate::group_commit_tests::{open_gated, open_mem, wait_for};
use crate::{Db, Durability, Options, WriteBatch};

type Key = Vec<u8>;
/// A value as written or read; `None` is a delete, or a missing key.
type Value = Option<Vec<u8>>;

// ---------------------------------------------------------------------------
// History
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Read {
    key: Key,
    got: Value,
    /// The transaction's own buffered write of `key` when it read, if any.
    own: Option<Value>,
}

/// A scan of `[lo, hi)`.
#[derive(Debug, Clone)]
struct Scan {
    lo: Key,
    hi: Key,
    got: Vec<(Key, Vec<u8>)>,
    /// The transaction's own buffered writes in the range when it scanned.
    own: BTreeMap<Key, Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Committed,
    Conflict,
    /// Nothing was queued: a snapshot read, or a transaction with no
    /// writes and no reads for update.
    NotQueued,
}

#[derive(Debug, Clone)]
struct TxnInfo {
    snapshot: u64,
    /// Keys written or read for update.
    checked: BTreeSet<Key>,
    reads: Vec<Read>,
    scans: Vec<Scan>,
}

#[derive(Debug, Clone)]
struct Op {
    tag: u64,
    /// The batch, in order.
    writes: Vec<(Key, Value)>,
    outcome: Outcome,
    /// `None` for a plain write.
    txn: Option<TxnInfo>,
}

// ---------------------------------------------------------------------------
// Checker
// ---------------------------------------------------------------------------

/// Every committed write, by key and sequence number.
#[derive(Default)]
struct Model(BTreeMap<Key, BTreeMap<u64, Value>>);

impl Model {
    fn at(&self, key: &[u8], seq: u64) -> Value {
        self.0
            .get(key)
            .and_then(|versions| versions.range(..=seq).next_back())
            .and_then(|(_, v)| v.clone())
    }

    /// The first write of `key` numbered in `(after, upto]`.
    fn written_in(&self, key: &[u8], after: u64, upto: u64) -> Option<u64> {
        if after >= upto {
            return None;
        }
        let versions = self.0.get(key)?;
        versions.range(after + 1..=upto).next().map(|(&s, _)| s)
    }

    fn range_at(&self, lo: &[u8], hi: &[u8], seq: u64) -> BTreeMap<Key, Vec<u8>> {
        self.0
            .range::<[u8], _>((std::ops::Bound::Included(lo), std::ops::Bound::Excluded(hi)))
            .filter_map(|(k, _)| self.at(k, seq).map(|v| (k.clone(), v)))
            .collect()
    }
}

fn show(v: &Value) -> String {
    match v {
        None => "nothing".to_owned(),
        Some(v) => format!("{:?}", String::from_utf8_lossy(v)),
    }
}

fn show_key(k: &[u8]) -> String {
    String::from_utf8_lossy(k).into_owned()
}

/// Checks a history against the commit records; returns every violation.
fn check(ops: &[Op], records: &[CommitRecord]) -> Vec<String> {
    let mut problems = Vec::new();
    let mut by_tag: HashMap<u64, CommitRecord> = HashMap::new();
    for r in records {
        if by_tag.insert(r.tag, *r).is_some() {
            problems.push(format!("two commit records for tag {:#x}", r.tag));
        }
    }

    // Rebuild the committed writes and match outcomes with records.
    let mut model = Model::default();
    let mut seqs = Vec::new();
    let mut matched = BTreeSet::new();
    for op in ops {
        let record = by_tag.get(&op.tag);
        if record.is_some() {
            matched.insert(op.tag);
        }
        match (op.outcome, record) {
            (Outcome::NotQueued, None) => {}
            (Outcome::NotQueued, Some(_)) => problems.push(format!(
                "tag {:#x} was never queued but has a commit record",
                op.tag
            )),
            (_, None) => problems.push(format!(
                "tag {:#x} ({:?}) has no commit record",
                op.tag, op.outcome
            )),
            (Outcome::Committed, Some(r)) if r.accepted => {
                if r.len != op.writes.len() as u64 {
                    problems.push(format!(
                        "tag {:#x} wrote {} entries, its record says {}",
                        op.tag,
                        op.writes.len(),
                        r.len
                    ));
                }
                for (i, (key, value)) in op.writes.iter().enumerate() {
                    let seq = r.point + 1 + i as u64;
                    seqs.push(seq);
                    model
                        .0
                        .entry(key.clone())
                        .or_default()
                        .insert(seq, value.clone());
                }
            }
            (Outcome::Conflict, Some(r)) if !r.accepted => {}
            (outcome, Some(r)) => problems.push(format!(
                "tag {:#x} returned {outcome:?} but its record says accepted = {}",
                op.tag, r.accepted
            )),
        }
    }
    for tag in by_tag.keys().filter(|t| !matched.contains(t)) {
        problems.push(format!("commit record for unknown tag {tag:#x}"));
    }
    seqs.sort_unstable();
    if let Some(i) = seqs
        .iter()
        .enumerate()
        .position(|(i, &s)| s != i as u64 + 1)
    {
        problems.push(format!(
            "sequence numbers are not 1..={}: position {i} holds {}",
            seqs.len(),
            seqs[i]
        ));
    }

    for op in ops {
        let Some(t) = &op.txn else { continue };
        let tag = op.tag;
        for r in &t.reads {
            let want = match &r.own {
                Some(own) => own.clone(),
                None => model.at(&r.key, t.snapshot),
            };
            if r.got != want {
                problems.push(format!(
                    "(a) tag {tag:#x} at snapshot {} read {} = {}, expected {}{}",
                    t.snapshot,
                    show_key(&r.key),
                    show(&r.got),
                    show(&want),
                    if r.own.is_some() {
                        " (its own write)"
                    } else {
                        ""
                    }
                ));
            }
        }
        for s in &t.scans {
            let mut want = model.range_at(&s.lo, &s.hi, t.snapshot);
            for (k, v) in &s.own {
                match v {
                    Some(v) => want.insert(k.clone(), v.clone()),
                    None => want.remove(k),
                };
            }
            let want: Vec<(Key, Vec<u8>)> = want.into_iter().collect();
            if s.got != want {
                problems.push(format!(
                    "(d) tag {tag:#x} at snapshot {} scanned [{}, {}): got {:?}, expected {:?}",
                    t.snapshot,
                    show_key(&s.lo),
                    show_key(&s.hi),
                    pairs(&s.got),
                    pairs(&want)
                ));
            }
        }
        let Some(r) = by_tag.get(&tag) else { continue };
        if op.outcome == Outcome::NotQueued {
            continue;
        }
        if t.snapshot > r.point {
            problems.push(format!(
                "tag {tag:#x}: snapshot {} is newer than its commit point {}",
                t.snapshot, r.point
            ));
        }
        let conflicts: Vec<String> = t
            .checked
            .iter()
            .filter_map(|k| {
                let seq = model.written_in(k, t.snapshot, r.point)?;
                Some(format!("{} at {seq}", show_key(k)))
            })
            .collect();
        match op.outcome {
            Outcome::Committed if !conflicts.is_empty() => problems.push(format!(
                "(b) tag {tag:#x} (snapshot {}, point {}) committed although {} was written after its snapshot",
                t.snapshot,
                r.point,
                conflicts.join(", ")
            )),
            Outcome::Conflict if conflicts.is_empty() => problems.push(format!(
                "(c) tag {tag:#x} (snapshot {}, point {}) was rejected, but none of {:?} was written in between",
                t.snapshot,
                r.point,
                t.checked.iter().map(|k| show_key(k)).collect::<Vec<_>>()
            )),
            _ => {}
        }
    }
    problems
}

fn pairs(items: &[(Key, Vec<u8>)]) -> Vec<(String, String)> {
    items
        .iter()
        .map(|(k, v)| (show_key(k), String::from_utf8_lossy(v).into_owned()))
        .collect()
}

// ---------------------------------------------------------------------------
// Workload
// ---------------------------------------------------------------------------

/// Keys `k00`..`k31`; half of the picks go to the first four, so that
/// transactions conflict often.
const KEYS: usize = 32;
const HOT: usize = 4;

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
    fn key(&mut self) -> Key {
        let i = if self.below(2) == 0 {
            self.below(HOT)
        } else {
            self.below(KEYS)
        };
        format!("k{i:02}").into_bytes()
    }
    /// A non-empty range `[lo, hi)` of the key space.
    fn range(&mut self) -> (Key, Key) {
        let lo = self.below(KEYS);
        let hi = lo + 1 + self.below(KEYS - lo);
        (
            format!("k{lo:02}").into_bytes(),
            format!("k{hi:02}").into_bytes(),
        )
    }
    fn durability(&mut self) -> Durability {
        match self.below(3) {
            0 => Durability::Sync,
            1 => Durability::Buffered,
            _ => Durability::None,
        }
    }
}

struct Cfg {
    seed: u64,
    ops: usize,
    threads: usize,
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

fn cfg() -> Cfg {
    let seed = env_u64("FERRITE_STRESS_SEED").unwrap_or_else(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(1, |d| d.as_nanos() as u64)
    });
    Cfg {
        seed,
        ops: env_u64("FERRITE_STRESS_OPS").unwrap_or(2000) as usize,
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

/// Options small enough that the workload flushes and compacts constantly.
fn tiny(concurrent: bool) -> Options {
    Options {
        write_buffer_size: 1024,
        block_size: 128,
        level0_file_compaction_trigger: 2,
        max_bytes_for_level_base: 2 * 1024,
        level_size_multiplier: 2,
        target_file_size: 1024,
        max_open_tables: 2,
        block_cache_bytes: 4 * 1024,
        concurrent_memtable_writes: concurrent,
        ..Options::default()
    }
}

fn collect_scan(
    iter: impl Iterator<Item = ferrite_core::Result<(Key, Vec<u8>)>>,
) -> Vec<(Key, Vec<u8>)> {
    iter.collect::<ferrite_core::Result<_>>()
        .expect("scans do not fail")
}

fn run_thread(db: &Db, cfg: &Cfg, t: usize) -> Vec<Op> {
    let mut rng = Rng(cfg.seed ^ (t as u64 + 1).wrapping_mul(0xD6E8_FEB8_6659_FD93));
    let mut ops = Vec::with_capacity(cfg.ops);
    for n in 1..=cfg.ops as u64 {
        let tag = ((t as u64 + 1) << 32) | n;
        let unique = |i: usize| format!("t{t}-{n}-{i}").into_bytes();
        let p = rng.below(100);
        if p < 20 {
            ops.push(plain_write(db, &mut rng, tag, unique));
        } else if p < 28 {
            ops.push(snapshot_reads(db, &mut rng, tag));
        } else {
            ops.push(transaction(db, &mut rng, tag, unique));
        }
    }
    ops
}

fn plain_write(db: &Db, rng: &mut Rng, tag: u64, unique: impl Fn(usize) -> Vec<u8>) -> Op {
    let mut writes: Vec<(Key, Value)> = Vec::new();
    for i in 0..1 + rng.below(2) {
        let key = rng.key();
        if writes.iter().any(|(k, _)| *k == key) {
            continue;
        }
        let value = (rng.below(6) != 0).then(|| unique(i));
        writes.push((key, value));
    }
    let mut batch = WriteBatch::new();
    for (k, v) in &writes {
        match v {
            Some(v) => batch.put(k, v),
            None => batch.delete(k),
        };
    }
    COMMIT_TAG.set(tag);
    db.write_with(&batch, rng.durability())
        .expect("plain writes succeed");
    Op {
        tag,
        writes,
        outcome: Outcome::Committed,
        txn: None,
    }
}

fn snapshot_reads(db: &Db, rng: &mut Rng, tag: u64) -> Op {
    let snap = db.snapshot();
    let reads = (0..2)
        .map(|_| {
            let key = rng.key();
            let got = snap.get(&key).expect("reads do not fail");
            Read {
                key,
                got,
                own: None,
            }
        })
        .collect();
    let (lo, hi) = rng.range();
    let got = collect_scan(snap.scan(lo.as_slice()..hi.as_slice()).unwrap());
    Op {
        tag,
        writes: Vec::new(),
        outcome: Outcome::NotQueued,
        txn: Some(TxnInfo {
            snapshot: snap.sequence(),
            checked: BTreeSet::new(),
            reads,
            scans: vec![Scan {
                lo,
                hi,
                got,
                own: BTreeMap::new(),
            }],
        }),
    }
}

#[derive(Clone, Copy)]
enum Step {
    Read,
    Write,
    Scan,
}

fn transaction(db: &Db, rng: &mut Rng, tag: u64, unique: impl Fn(usize) -> Vec<u8>) -> Op {
    let mut txn = db.transaction();
    let mut info = TxnInfo {
        snapshot: txn.snapshot().sequence(),
        checked: BTreeSet::new(),
        reads: Vec::new(),
        scans: Vec::new(),
    };
    let mut own: BTreeMap<Key, Value> = BTreeMap::new();
    // 1-4 reads, 1-3 writes (none one time in 16), a scan one time in 5,
    // in random order.
    let mut steps = vec![Step::Read; 1 + rng.below(4)];
    if rng.below(16) != 0 {
        steps.extend(vec![Step::Write; 1 + rng.below(3)]);
    }
    if rng.below(5) == 0 {
        steps.push(Step::Scan);
    }
    for i in (1..steps.len()).rev() {
        steps.swap(i, rng.below(i + 1));
    }
    for (i, step) in steps.into_iter().enumerate() {
        match step {
            Step::Read => {
                let key = rng.key();
                let own_write = own.get(&key).cloned();
                let got = if rng.below(3) == 0 {
                    info.checked.insert(key.clone());
                    txn.get_for_update(&key)
                } else {
                    txn.get(&key)
                }
                .expect("reads do not fail");
                info.reads.push(Read {
                    key,
                    got,
                    own: own_write,
                });
            }
            Step::Write => {
                let key = rng.key();
                let value = (rng.below(8) != 0).then(|| unique(i));
                match &value {
                    Some(v) => txn.put(&key, v),
                    None => txn.delete(&key),
                }
                info.checked.insert(key.clone());
                own.insert(key, value);
            }
            Step::Scan => {
                let (lo, hi) = rng.range();
                let got = collect_scan(txn.scan(lo.as_slice()..hi.as_slice()).unwrap());
                let own_in_range = own
                    .range(lo.clone()..hi.clone())
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                info.scans.push(Scan {
                    lo,
                    hi,
                    got,
                    own: own_in_range,
                });
            }
        }
        if rng.below(4) == 0 {
            std::thread::yield_now(); // let others commit in between
        }
    }
    COMMIT_TAG.set(tag);
    let queued = !info.checked.is_empty();
    let outcome = match txn.commit_with(rng.durability()) {
        Ok(()) if queued => Outcome::Committed,
        Ok(()) => Outcome::NotQueued,
        Err(e) if e.is_conflict() => Outcome::Conflict,
        Err(e) => panic!("commit failed: {e}"),
    };
    Op {
        tag,
        // The transaction's batch is in key order.
        writes: own.into_iter().collect(),
        outcome,
        txn: Some(info),
    }
}

/// Runs the workload on a fresh database and returns the violations the
/// checker finds.
fn run_workload(cfg: &Cfg, concurrent: bool, skip_same_group_check: bool) -> Vec<String> {
    let db = open_mem(&Arc::new(MemFs::new()), tiny(concurrent));
    *db.inner.commit_log.lock().unwrap() = Some(Vec::new());
    db.inner
        .skip_same_group_check
        .store(skip_same_group_check, Ordering::SeqCst);
    let mut ops: Vec<Op> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..cfg.threads)
            .map(|t| {
                let db = &db;
                s.spawn(move || run_thread(db, cfg, t))
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().expect("worker panicked"))
            .collect()
    });
    // The final state, once everyone is done.
    let snap = db.snapshot();
    let (lo, hi) = (b"k".to_vec(), b"l".to_vec());
    let got = collect_scan(snap.scan(lo.as_slice()..hi.as_slice()).unwrap());
    ops.push(Op {
        tag: 0,
        writes: Vec::new(),
        outcome: Outcome::NotQueued,
        txn: Some(TxnInfo {
            snapshot: snap.sequence(),
            checked: BTreeSet::new(),
            reads: Vec::new(),
            scans: vec![Scan {
                lo,
                hi,
                got,
                own: BTreeMap::new(),
            }],
        }),
    });
    drop(snap);

    let records = db.inner.commit_log.lock().unwrap().take().unwrap();
    let count = |o: Outcome| {
        ops.iter()
            .filter(|op| op.outcome == o && op.txn.is_some())
            .count()
    };
    let (committed, conflicts) = (count(Outcome::Committed), count(Outcome::Conflict));
    let stats = db.stats();
    let compacted: u64 = stats.levels.iter().map(|l| l.bytes_compacted).sum();
    eprintln!(
        "seed {}: {} ops, {committed} txns committed, {conflicts} conflicted, {} records, \
         {} groups inserted concurrently, {} bytes flushed, {compacted} bytes compacted",
        cfg.seed,
        ops.len(),
        records.len(),
        db.inner.concurrent_groups.load(Ordering::SeqCst),
        stats.levels[0].bytes_written,
    );
    let mut problems = check(&ops, &records);
    if cfg.threads > 1 && cfg.ops >= 100 && (conflicts == 0 || committed == 0 || compacted == 0) {
        problems.push("the workload should commit, conflict and compact".to_owned());
    }
    problems
}

fn snapshot_isolation(concurrent: bool, name: &'static str) {
    let cfg = cfg();
    let _guard = SeedGuard(&cfg, name);
    let problems = run_workload(&cfg, concurrent, false);
    assert!(
        problems.is_empty(),
        "{name}: {} violation(s), seed {}:\n{}",
        problems.len(),
        cfg.seed,
        problems.join("\n")
    );
}

#[test]
fn snapshot_isolation_with_concurrent_inserts() {
    snapshot_isolation(true, "snapshot_isolation_with_concurrent_inserts");
}

#[test]
fn snapshot_isolation_with_leader_inserts() {
    snapshot_isolation(false, "snapshot_isolation_with_leader_inserts");
}

/// With the same-group check off, transactions that conflict with an
/// earlier member of their own group commit, and (b) must say so. It takes
/// two of them in one group, which the workload makes likely but cannot
/// force, so a few short runs are allowed.
#[test]
fn control_the_workload_catches_a_skipped_same_group_check() {
    let mut cfg = cfg();
    cfg.ops = cfg.ops.min(500);
    cfg.threads = cfg.threads.max(4);
    for attempt in 0..5 {
        cfg.seed = cfg.seed.wrapping_add(attempt);
        let problems = run_workload(&cfg, attempt % 2 == 0, true);
        if problems.iter().any(|p| p.starts_with("(b)")) {
            return;
        }
    }
    panic!("five runs without the same-group check all passed (b)");
}

// ---------------------------------------------------------------------------
// Negative controls: the checker must be able to fail
// ---------------------------------------------------------------------------

fn v(s: &str) -> Value {
    Some(s.as_bytes().to_vec())
}

fn writes(w: &[(&str, Option<&str>)]) -> Vec<(Key, Value)> {
    w.iter()
        .map(|(k, val)| (k.as_bytes().to_vec(), val.and_then(v)))
        .collect()
}

fn plain(tag: u64, w: &[(&str, Option<&str>)]) -> Op {
    Op {
        tag,
        writes: writes(w),
        outcome: Outcome::Committed,
        txn: None,
    }
}

fn txn(
    tag: u64,
    snapshot: u64,
    checked: &[&str],
    w: &[(&str, Option<&str>)],
    outcome: Outcome,
) -> Op {
    Op {
        tag,
        writes: writes(w),
        outcome,
        txn: Some(TxnInfo {
            snapshot,
            checked: checked.iter().map(|k| k.as_bytes().to_vec()).collect(),
            reads: Vec::new(),
            scans: Vec::new(),
        }),
    }
}

fn read(key: &str, got: Option<&str>, own: Option<Option<&str>>) -> Read {
    Read {
        key: key.as_bytes().to_vec(),
        got: got.and_then(v),
        own: own.map(|o| o.and_then(v)),
    }
}

fn record(tag: u64, accepted: bool, point: u64, len: u64) -> CommitRecord {
    CommitRecord {
        tag,
        accepted,
        point,
        len,
    }
}

/// A legal history:
///
/// * seq 1: plain `k = a`; seq 2: plain `j = b`;
/// * txn 3 (snapshot 2) reads `k = a`, writes `k = c` at seq 3;
/// * txn 4 (snapshot 2) writes `k`: conflicts with txn 3;
/// * in one group: plain delete of `j` at seq 4, then txn 6 (snapshot 3),
///   which read `j` for update: conflicts with the tombstone of the member
///   before it;
/// * a snapshot scan at 4 sees only `k = c`.
fn legal() -> (Vec<Op>, Vec<CommitRecord>) {
    let mut t3 = txn(3, 2, &["k"], &[("k", Some("c"))], Outcome::Committed);
    t3.txn.as_mut().unwrap().reads = vec![
        read("k", Some("a"), None),
        read("k", Some("c"), Some(Some("c"))),
    ];
    let mut t6 = txn(6, 3, &["j", "m"], &[("m", Some("e"))], Outcome::Conflict);
    t6.txn.as_mut().unwrap().reads = vec![read("j", Some("b"), None)];
    let mut scan = txn(7, 4, &[], &[], Outcome::NotQueued);
    scan.txn.as_mut().unwrap().scans = vec![Scan {
        lo: b"a".to_vec(),
        hi: b"z".to_vec(),
        got: vec![(b"k".to_vec(), b"c".to_vec())],
        own: BTreeMap::new(),
    }];
    let ops = vec![
        plain(1, &[("k", Some("a"))]),
        plain(2, &[("j", Some("b"))]),
        t3,
        txn(4, 2, &["k"], &[("k", Some("d"))], Outcome::Conflict),
        plain(5, &[("j", None)]),
        t6,
        scan,
    ];
    let records = vec![
        record(1, true, 0, 1),
        record(2, true, 1, 1),
        record(3, true, 2, 1),
        record(4, false, 3, 0),
        record(5, true, 3, 1),
        record(6, false, 4, 0),
    ];
    (ops, records)
}

fn op_mut(ops: &mut [Op], tag: u64) -> &mut Op {
    ops.iter_mut().find(|o| o.tag == tag).unwrap()
}

fn txn_mut(ops: &mut [Op], tag: u64) -> &mut TxnInfo {
    op_mut(ops, tag).txn.as_mut().unwrap()
}

fn assert_flags(ops: &[Op], records: &[CommitRecord], rule: &str) {
    let problems = check(ops, records);
    assert!(
        problems.iter().any(|p| p.starts_with(rule)),
        "expected a {rule} violation, got {problems:?}"
    );
}

#[test]
fn checker_accepts_a_legal_history() {
    let (ops, records) = legal();
    assert_eq!(check(&ops, &records), Vec::<String>::new());
}

#[test]
fn checker_flags_a_stale_read() {
    let (mut ops, records) = legal();
    txn_mut(&mut ops, 3).reads[0].got = None;
    assert_flags(&ops, &records, "(a)");
}

#[test]
fn checker_flags_a_read_that_misses_its_own_write() {
    let (mut ops, records) = legal();
    txn_mut(&mut ops, 3).reads[1].got = v("a");
    assert_flags(&ops, &records, "(a)");
}

#[test]
fn checker_flags_a_read_from_after_the_snapshot() {
    let (mut ops, records) = legal();
    txn_mut(&mut ops, 6).reads[0].got = None; // `j` is deleted at 4 > 3
    assert_flags(&ops, &records, "(a)");
}

#[test]
fn checker_flags_a_lost_update() {
    // Txn 3 began before `k = a` (seq 1) and still committed.
    let (mut ops, records) = legal();
    let t = txn_mut(&mut ops, 3);
    t.snapshot = 0;
    t.reads.clear();
    assert_flags(&ops, &records, "(b)");
}

#[test]
fn checker_flags_a_missed_same_group_tombstone() {
    // Txn 6 committed (writing `m` at 5) although the member before it in
    // its group deleted `j`, which it read for update.
    let (mut ops, mut records) = legal();
    op_mut(&mut ops, 6).outcome = Outcome::Committed;
    records[5] = record(6, true, 4, 1);
    assert_flags(&ops, &records, "(b)");
}

#[test]
fn checker_flags_a_conflict_with_nothing_newer() {
    let (mut ops, records) = legal();
    txn_mut(&mut ops, 4).snapshot = 3; // already saw txn 3's write
    assert_flags(&ops, &records, "(c)");
}

#[test]
fn checker_flags_a_conflict_on_a_key_it_did_not_check() {
    let (mut ops, records) = legal();
    let t = txn_mut(&mut ops, 6);
    t.checked.remove(&b"j"[..]);
    t.reads.clear();
    assert_flags(&ops, &records, "(c)");
}

#[test]
fn checker_flags_a_conflict_with_a_later_write() {
    // Txn 4 was validated before txn 3 wrote `k`.
    let (ops, mut records) = legal();
    records[3] = record(4, false, 2, 0);
    assert_flags(&ops, &records, "(c)");
}

#[test]
fn checker_flags_a_scan_showing_a_deleted_key() {
    let (mut ops, records) = legal();
    txn_mut(&mut ops, 7).scans[0]
        .got
        .insert(0, (b"j".to_vec(), b"b".to_vec()));
    assert_flags(&ops, &records, "(d)");
}

#[test]
fn checker_flags_a_scan_missing_its_own_write() {
    let (mut ops, records) = legal();
    txn_mut(&mut ops, 7).scans[0]
        .own
        .insert(b"n".to_vec(), v("own"));
    assert_flags(&ops, &records, "(d)");
}

#[test]
fn checker_flags_inconsistent_records() {
    let (ops, mut records) = legal();
    records.remove(2); // txn 3 has no record, and seq 3 is a gap
    let problems = check(&ops, &records);
    assert!(
        problems.iter().any(|p| p.contains("no commit record")),
        "{problems:?}"
    );
    assert!(
        problems.iter().any(|p| p.contains("not 1..=")),
        "{problems:?}"
    );

    let (ops, mut records) = legal();
    records[3].accepted = true; // txn 4 returned a conflict
    let problems = check(&ops, &records);
    assert!(
        problems.iter().any(|p| p.contains("accepted = true")),
        "{problems:?}"
    );
}

/// Two transactions from one snapshot write `k` in one group, behind a
/// blocked plain write; returns the history check.
fn same_group_history(skip_same_group_check: bool) -> Vec<String> {
    let (_mem, gate, db) = open_gated(Options::default());
    *db.inner.commit_log.lock().unwrap() = Some(Vec::new());
    db.inner
        .skip_same_group_check
        .store(skip_same_group_check, Ordering::SeqCst);
    COMMIT_TAG.set(1);
    db.put("k", "v0").unwrap();
    COMMIT_TAG.set(0);
    let mut a = db.transaction();
    let mut b = db.transaction();
    let snapshot = a.snapshot().sequence();
    a.put("k", "a");
    b.put("k", "b");
    gate.arm();
    let (ra, rb) = std::thread::scope(|s| {
        let leader = s.spawn(|| {
            COMMIT_TAG.set(2);
            let mut batch = WriteBatch::new();
            batch.put("leader", "v");
            db.write_with(&batch, Durability::Sync)
        });
        gate.wait_until_blocked();
        let ha = s.spawn(move || {
            COMMIT_TAG.set(3);
            a.commit_with(Durability::Sync)
        });
        wait_for("a to queue", || db.inner.queue_len() == 2);
        let hb = s.spawn(move || {
            COMMIT_TAG.set(4);
            b.commit_with(Durability::Sync)
        });
        wait_for("b to queue", || db.inner.queue_len() == 3);
        gate.release();
        leader.join().unwrap().unwrap();
        (ha.join().unwrap(), hb.join().unwrap())
    });
    let outcome = |r: ferrite_core::Result<()>| match r {
        Ok(()) => Outcome::Committed,
        Err(e) if e.is_conflict() => Outcome::Conflict,
        Err(e) => panic!("{e}"),
    };
    let ops = vec![
        plain(1, &[("k", Some("v0"))]),
        plain(2, &[("leader", Some("v"))]),
        txn(3, snapshot, &["k"], &[("k", Some("a"))], outcome(ra)),
        txn(4, snapshot, &["k"], &[("k", Some("b"))], outcome(rb)),
    ];
    let records = db.inner.commit_log.lock().unwrap().take().unwrap();
    assert_eq!(records.len(), 4, "{records:?}");
    check(&ops, &records)
}

#[test]
fn same_group_conflict_passes_the_checker() {
    assert_eq!(same_group_history(false), Vec::<String>::new());
}

#[test]
fn control_skipping_the_same_group_check_violates_first_committer_wins() {
    let problems = same_group_history(true);
    assert!(
        problems.len() == 1 && problems[0].starts_with("(b) tag 0x4"),
        "{problems:?}"
    );
}
