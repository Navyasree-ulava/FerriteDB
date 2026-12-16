//! Multi-threaded stress tests checked against a recorded history.
//!
//! Every operation is stamped with a global logical clock when it is invoked
//! and when it responds. The checker then looks for results that no
//! linearization could explain, using only real-time order:
//!
//! * a read may not return a value whose write was invoked after the read
//!   responded (no reads from the future);
//! * a read may not return a write that a later write (invoked after the first
//!   one responded) had already overwritten before the read was invoked (no
//!   stale reads);
//! * if read r1 responded before read r2 was invoked, r2 may not return a
//!   write that is strictly older than the one r1 returned (monotonic reads);
//! * every key in a scan is judged like a read over the scan's interval, so
//!   absent keys count too; scans must be sorted with unique keys;
//! * the two keys of a batch pair are never seen unequal (atomic batches).
//!
//! The check is sound (it never rejects a legal history) but not complete.
//!
//! Alongside the workload, snapshot readers check repeatable reads: each
//! takes a snapshot, reads every key, lets the writers churn (sometimes
//! forcing a flush), reads every key again and scans; all three must agree.
//!
//! Environment variables: `FERRITE_STRESS_SEED`, `FERRITE_STRESS_OPS`
//! (operations per thread) and `FERRITE_STRESS_THREADS`. See `docs/TESTING.md`.

mod common;

use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::{DIR, small_options};
use ferritedb::{Db, Durability, FileSystem, MemFs, StdFs, WriteBatch};

// ---------------------------------------------------------------------------
// History and checker
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum Event {
    /// `val: None` is a delete.
    Write {
        key: Vec<u8>,
        val: Option<u64>,
        inv: u64,
        resp: u64,
    },
    Read {
        key: Vec<u8>,
        res: Option<u64>,
        inv: u64,
        resp: u64,
    },
    /// Keys in `[lo, hi)`; `hi: None` is unbounded.
    Scan {
        lo: Vec<u8>,
        hi: Option<Vec<u8>>,
        items: Vec<(Vec<u8>, u64)>,
        inv: u64,
        resp: u64,
    },
    /// The database returned bytes that no writer produced.
    Corrupt(String),
}

struct Write {
    val: Option<u64>,
    inv: u64,
    resp: u64,
}

/// Every write to one key, plus a virtual delete at time 0 for the initial
/// empty state.
struct KeyHist {
    writes: Vec<Write>,
    by_val: HashMap<u64, usize>,
    deletes: Vec<usize>,
    /// Write indexes ordered by invocation time, and the suffix minimum of
    /// the response times in that order.
    inv_sorted: Vec<u64>,
    suffix_min_resp: Vec<u64>,
}

impl KeyHist {
    fn new(mut writes: Vec<Write>, problems: &mut Vec<String>, key: &[u8]) -> KeyHist {
        writes.insert(
            0,
            Write {
                val: None,
                inv: 0,
                resp: 0,
            },
        );
        let mut by_val = HashMap::new();
        let mut deletes = Vec::new();
        for (i, w) in writes.iter().enumerate() {
            match w.val {
                None => deletes.push(i),
                Some(v) => {
                    if by_val.insert(v, i).is_some() {
                        problems.push(format!(
                            "harness bug: value {v:#x} written twice to {key:?}"
                        ));
                    }
                }
            }
        }
        let mut order: Vec<usize> = (0..writes.len()).collect();
        order.sort_by_key(|&i| writes[i].inv);
        let inv_sorted = order.iter().map(|&i| writes[i].inv).collect();
        let mut suffix_min_resp = vec![u64::MAX; order.len()];
        let mut min = u64::MAX;
        for (pos, &i) in order.iter().enumerate().rev() {
            min = min.min(writes[i].resp);
            suffix_min_resp[pos] = min;
        }
        KeyHist {
            writes,
            by_val,
            deletes,
            inv_sorted,
            suffix_min_resp,
        }
    }

    /// Was write `w` certainly overwritten before time `read_inv`? True when
    /// some write started after `w` finished and itself finished before the
    /// read started.
    fn stale(&self, w: usize, read_inv: u64) -> bool {
        let after = self.writes[w].resp;
        let p = self.inv_sorted.partition_point(|&inv| inv <= after);
        p < self.inv_sorted.len() && self.suffix_min_resp[p] < read_inv
    }

    /// The writes a read over `[inv, resp]` returning `res` may have observed,
    /// as (earliest invoke, latest response), or why there are none.
    fn observe(&self, res: Option<u64>, inv: u64, resp: u64) -> Result<(u64, u64), String> {
        match res {
            Some(v) => {
                let &w = self
                    .by_val
                    .get(&v)
                    .ok_or_else(|| format!("returned {v:#x}, which was never written"))?;
                let wr = &self.writes[w];
                if wr.inv > resp {
                    return Err(format!(
                        "returned {v:#x} from a write invoked after the read responded"
                    ));
                }
                if self.stale(w, inv) {
                    return Err(format!(
                        "returned {v:#x}, which was overwritten before the read began"
                    ));
                }
                Ok((wr.inv, wr.resp))
            }
            None => {
                let ok: Vec<&Write> = self
                    .deletes
                    .iter()
                    .filter(|&&d| self.writes[d].inv < resp && !self.stale(d, inv))
                    .map(|&d| &self.writes[d])
                    .collect();
                if ok.is_empty() {
                    return Err(
                        "returned nothing, but the key had been written and not deleted".into(),
                    );
                }
                Ok((
                    ok.iter().map(|w| w.inv).min().unwrap(),
                    ok.iter().map(|w| w.resp).max().unwrap(),
                ))
            }
        }
    }
}

/// One observation of one key (a get, or one key of a scan).
struct Obs {
    inv: u64,
    resp: u64,
    min_inv: u64,
    max_resp: u64,
}

const MAX_REPORTED: usize = 12;

fn check(events: &[Event], pairs: &[(Vec<u8>, Vec<u8>)]) -> Vec<String> {
    let mut problems = Vec::new();

    let mut writes: BTreeMap<Vec<u8>, Vec<Write>> = BTreeMap::new();
    for e in events {
        match e {
            Event::Write {
                key,
                val,
                inv,
                resp,
            } => writes.entry(key.clone()).or_default().push(Write {
                val: *val,
                inv: *inv,
                resp: *resp,
            }),
            Event::Read { key, .. } => {
                writes.entry(key.clone()).or_default();
            }
            Event::Corrupt(msg) => problems.push(format!("corrupt value: {msg}")),
            Event::Scan { .. } => {}
        }
    }
    let mut hist: BTreeMap<Vec<u8>, KeyHist> = BTreeMap::new();
    for (key, w) in writes {
        let h = KeyHist::new(w, &mut problems, &key);
        hist.insert(key, h);
    }

    let mut obs: BTreeMap<&[u8], Vec<Obs>> = BTreeMap::new();
    let mut record =
        |key: &'_ [u8], res: Option<u64>, inv: u64, resp: u64, what: &str, p: &mut Vec<String>| {
            let Some((k, h)) = hist.get_key_value(key) else {
                p.push(format!("{what} of unknown key {key:?}"));
                return;
            };
            match h.observe(res, inv, resp) {
                Ok((min_inv, max_resp)) => obs.entry(k).or_default().push(Obs {
                    inv,
                    resp,
                    min_inv,
                    max_resp,
                }),
                Err(why) => p.push(format!("{what} of {key:?} [{inv}, {resp}] {why}")),
            }
        };

    for e in events {
        match e {
            Event::Read {
                key,
                res,
                inv,
                resp,
            } => record(key, *res, *inv, *resp, "get", &mut problems),
            Event::Scan {
                lo,
                hi,
                items,
                inv,
                resp,
            } => {
                if items.windows(2).any(|w| w[0].0 >= w[1].0) {
                    problems.push(format!("scan [{inv}, {resp}] is not strictly sorted"));
                    continue;
                }
                let in_range =
                    |k: &[u8]| k >= lo.as_slice() && hi.as_ref().is_none_or(|h| k < h.as_slice());
                if let Some((k, _)) = items.iter().find(|(k, _)| !in_range(k)) {
                    problems.push(format!(
                        "scan [{inv}, {resp}] returned out-of-range key {k:?}"
                    ));
                    continue;
                }
                let found: HashMap<&[u8], u64> =
                    items.iter().map(|(k, v)| (k.as_slice(), *v)).collect();
                if let Some((k, _)) = items.iter().find(|(k, _)| !hist.contains_key(k)) {
                    problems.push(format!("scan [{inv}, {resp}] returned unknown key {k:?}"));
                    continue;
                }
                for key in hist.keys().filter(|k| in_range(k)) {
                    record(
                        key,
                        found.get(key.as_slice()).copied(),
                        *inv,
                        *resp,
                        "scan",
                        &mut problems,
                    );
                }
                for (a, b) in pairs {
                    if in_range(a) && in_range(b) {
                        let (va, vb) = (found.get(a.as_slice()), found.get(b.as_slice()));
                        if va != vb {
                            problems.push(format!(
                                "scan [{inv}, {resp}] saw a torn pair {a:?}={va:x?} {b:?}={vb:x?}"
                            ));
                        }
                    }
                }
            }
            Event::Write { .. } | Event::Corrupt(_) => {}
        }
    }

    // Monotonic reads: an observation that finished before another began
    // bounds it from below. A violation needs every candidate write of the
    // later observation to precede every candidate of the earlier one.
    for (key, list) in &mut obs {
        let mut by_resp: Vec<&Obs> = list.iter().collect();
        by_resp.sort_by_key(|o| o.resp);
        let mut by_inv: Vec<&Obs> = list.iter().collect();
        by_inv.sort_by_key(|o| o.inv);
        let (mut i, mut best) = (0, 0u64);
        for later in by_inv {
            while i < by_resp.len() && by_resp[i].resp < later.inv {
                best = best.max(by_resp[i].min_inv);
                i += 1;
            }
            if best > later.max_resp {
                problems.push(format!(
                    "non-monotonic reads of {key:?}: an earlier read saw a write invoked at {best}, \
                     a later read [{}, {}] saw one that finished at {}",
                    later.inv, later.resp, later.max_resp
                ));
                break;
            }
        }
    }

    problems.truncate(MAX_REPORTED);
    problems
}

// ---------------------------------------------------------------------------
// Workloads
// ---------------------------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Rng {
        Rng(seed)
    }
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
        ops: env_u64("FERRITE_STRESS_OPS").unwrap_or(600) as usize,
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

#[derive(Clone, Copy, Debug)]
enum Kind {
    /// Every key has one writer, which writes increasing values.
    Registers,
    /// Batches write two keys with the same value; scans must see them equal.
    Pairs,
    /// Any thread writes any key; all values are unique.
    Multi,
    /// Like `Multi`, with deletes.
    MultiDelete,
}

/// A value that identifies its write: thread and counter, padded to a
/// length and byte pattern derived from the id so torn bytes are noticed.
fn encode(id: u64) -> Vec<u8> {
    let mut v = id.to_be_bytes().to_vec();
    v.resize(8 + (id % 40) as usize, id as u8);
    v
}

fn decode(v: &[u8]) -> Result<u64, String> {
    let head: [u8; 8] = v
        .get(..8)
        .and_then(|h| h.try_into().ok())
        .ok_or_else(|| format!("{v:?} is too short"))?;
    let id = u64::from_be_bytes(head);
    if encode(id) == v {
        Ok(id)
    } else {
        Err(format!("{v:?} does not match its id {id:#x}"))
    }
}

fn durability(rng: &mut Rng) -> Durability {
    match rng.below(100) {
        0..15 => Durability::Sync,
        15..70 => Durability::Buffered,
        _ => Durability::None,
    }
}

type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

fn universe(kind: Kind, threads: usize) -> (Vec<Vec<u8>>, Pairs) {
    match kind {
        Kind::Registers => {
            let n = (2 * threads).max(8);
            (
                (0..n).map(|i| format!("r{i:02}").into_bytes()).collect(),
                vec![],
            )
        }
        Kind::Pairs => {
            let pairs: Vec<_> = (0..5)
                .map(|i| {
                    (
                        format!("p{i:02}a").into_bytes(),
                        format!("p{i:02}b").into_bytes(),
                    )
                })
                .collect();
            let keys = pairs
                .iter()
                .flat_map(|(a, b)| [a.clone(), b.clone()])
                .collect();
            (keys, pairs)
        }
        Kind::Multi | Kind::MultiDelete => (
            (0..6).map(|i| format!("m{i:02}").into_bytes()).collect(),
            vec![],
        ),
    }
}

fn run_thread(db: &Db, clock: &AtomicU64, kind: Kind, cfg: &Cfg, t: usize) -> Vec<Event> {
    let (keys, pairs) = universe(kind, cfg.threads);
    let mut rng = Rng::new(cfg.seed ^ (t as u64 + 1).wrapping_mul(0xD6E8_FEB8_6659_FD93));
    let mut events = Vec::new();
    let mut counter = 0u64;
    let stamp = || clock.fetch_add(1, Ordering::SeqCst) + 1;

    for _ in 0..cfg.ops {
        match rng.below(100) {
            // Write.
            0..50 => {
                let mut batch = WriteBatch::new();
                let mut targets: Vec<Vec<u8>> = Vec::new();
                let delete = match kind {
                    Kind::Registers | Kind::Multi => false,
                    Kind::Pairs | Kind::MultiDelete => rng.below(100) < 20,
                };
                match kind {
                    Kind::Registers => {
                        let mine: Vec<_> = keys.iter().skip(t).step_by(cfg.threads).collect();
                        if mine.is_empty() {
                            continue;
                        }
                        targets.push(mine[rng.below(mine.len())].clone());
                    }
                    Kind::Pairs => {
                        let (a, b) = &pairs[rng.below(pairs.len())];
                        targets.extend([a.clone(), b.clone()]);
                    }
                    Kind::Multi | Kind::MultiDelete => {
                        targets.push(keys[rng.below(keys.len())].clone())
                    }
                }
                counter += 1;
                let id = ((t as u64 + 1) << 40) | counter;
                for k in &targets {
                    if delete {
                        batch.delete(k);
                    } else {
                        batch.put(k, encode(id));
                    }
                }
                let d = durability(&mut rng);
                let inv = stamp();
                db.write_with(&batch, d).expect("write");
                let resp = stamp();
                let val = (!delete).then_some(id);
                for key in targets {
                    events.push(Event::Write {
                        key,
                        val,
                        inv,
                        resp,
                    });
                }
            }
            // Get.
            50..85 => {
                let key = keys[rng.below(keys.len())].clone();
                let inv = stamp();
                let got = db.get(&key).expect("get");
                let resp = stamp();
                match got.as_deref().map(decode).transpose() {
                    Ok(res) => events.push(Event::Read {
                        key,
                        res,
                        inv,
                        resp,
                    }),
                    Err(msg) => events.push(Event::Corrupt(msg)),
                }
            }
            // Scan.
            _ => {
                let (lo, hi) = if rng.below(100) < 50 {
                    (Vec::new(), None)
                } else {
                    let mut sorted = keys.clone();
                    sorted.sort();
                    let (i, j) = (rng.below(sorted.len()), rng.below(sorted.len()));
                    let (i, j) = (i.min(j), i.max(j));
                    (sorted[i].clone(), sorted.get(j + 1).cloned())
                };
                events.push(scan(db, clock, lo, hi));
            }
        }
    }
    events
}

fn scan(db: &Db, clock: &AtomicU64, lo: Vec<u8>, hi: Option<Vec<u8>>) -> Event {
    let end = hi.clone().map_or(Bound::Unbounded, Bound::Excluded);
    let inv = clock.fetch_add(1, Ordering::SeqCst) + 1;
    let got: Result<Vec<_>, _> = db
        .scan::<Vec<u8>>((Bound::Included(lo.clone()), end))
        .expect("scan")
        .collect();
    let resp = clock.fetch_add(1, Ordering::SeqCst) + 1;
    let mut items = Vec::new();
    for (k, v) in got.expect("scan item") {
        match decode(&v) {
            Ok(id) => items.push((k, id)),
            Err(msg) => return Event::Corrupt(msg),
        }
    }
    Event::Scan {
        lo,
        hi,
        items,
        inv,
        resp,
    }
}

/// Snapshot readers running next to the workload.
const SNAPSHOT_READERS: usize = 2;

/// Repeatable reads: takes snapshots until `done` (at least two), and for
/// each reads every key, lets the writers churn, reads every key again and
/// scans. Returns the differences found.
fn snapshot_reader(db: &Db, kind: Kind, cfg: &Cfg, done: &AtomicBool, r: usize) -> Vec<String> {
    let (keys, pairs) = universe(kind, cfg.threads);
    let mut rng = Rng::new(cfg.seed ^ (r as u64 + 1).wrapping_mul(0xA076_1D64_78BD_642F));
    let mut problems = Vec::new();
    let mut rounds = 0;
    while (rounds < 2 || !done.load(Ordering::SeqCst)) && problems.len() < MAX_REPORTED {
        rounds += 1;
        let snap = db.snapshot();
        let read_all = || -> BTreeMap<Vec<u8>, Vec<u8>> {
            keys.iter()
                .filter_map(|k| Some((k.clone(), snap.get(k).expect("snapshot get")?)))
                .collect()
        };
        let first = read_all();
        // Churn: the writers keep going; sometimes force a flush (and so
        // compactions) while the snapshot is held.
        if rng.below(16) == 0 {
            db.flush().expect("flush");
        } else {
            std::thread::sleep(Duration::from_micros(rng.below(2000) as u64));
        }
        let second = read_all();
        let scanned: Result<BTreeMap<_, _>, _> =
            snap.scan::<&[u8]>(..).expect("snapshot scan").collect();
        let scanned = scanned.expect("snapshot scan item");
        let seq = snap.sequence();
        if first != second {
            problems.push(format!("snapshot {seq}: two reads of the keys differ"));
        }
        if first != scanned {
            problems.push(format!("snapshot {seq}: the scan differs from the reads"));
        }
        for (k, v) in &first {
            if let Err(msg) = decode(v) {
                problems.push(format!("snapshot {seq}: key {k:?}: {msg}"));
            }
        }
        for (a, b) in &pairs {
            if first.get(a) != first.get(b) {
                problems.push(format!("snapshot {seq}: pair {a:?} is torn"));
            }
        }
        drop(snap);
        // Gaps with no snapshot let compaction discard old versions again;
        // otherwise every version is kept and the scans grow with history.
        // Sleeping also leaves the CPU to the writers.
        std::thread::sleep(Duration::from_millis(5));
    }
    problems
}

fn stress(db: Db, kind: Kind, name: &'static str) {
    let cfg = cfg();
    let _guard = SeedGuard(&cfg, name);
    let clock = AtomicU64::new(0);
    let done = AtomicBool::new(false);
    let (mut events, snapshot_problems): (Vec<Event>, Vec<String>) = std::thread::scope(|s| {
        let readers: Vec<_> = (0..SNAPSHOT_READERS)
            .map(|r| {
                let (db, cfg, done) = (&db, &cfg, &done);
                s.spawn(move || snapshot_reader(db, kind, cfg, done, r))
            })
            .collect();
        let handles: Vec<_> = (0..cfg.threads)
            .map(|t| {
                let (db, clock, cfg) = (&db, &clock, &cfg);
                s.spawn(move || run_thread(db, clock, kind, cfg, t))
            })
            .collect();
        let events = handles
            .into_iter()
            .flat_map(|h| h.join().expect("worker panicked"))
            .collect();
        done.store(true, Ordering::SeqCst);
        let problems = readers
            .into_iter()
            .flat_map(|h| h.join().expect("snapshot reader panicked"))
            .collect();
        (events, problems)
    });
    // Once everything has finished, the database must show the last values.
    events.push(scan(&db, &clock, Vec::new(), None));

    let (_, pairs) = universe(kind, cfg.threads);
    let mut problems = check(&events, &pairs);
    problems.extend(snapshot_problems);
    assert!(
        problems.is_empty(),
        "{name} ({kind:?}): {} violation(s), seed {}:\n{}",
        problems.len(),
        cfg.seed,
        problems.join("\n")
    );
}

fn on_memfs(kind: Kind, name: &'static str) {
    let fs = MemFs::new();
    let db = Db::open_with_fs(
        Arc::new(fs) as Arc<dyn FileSystem>,
        DIR,
        small_options(1024),
    )
    .unwrap();
    stress(db, kind, name);
}

fn on_stdfs(kind: Kind, name: &'static str) {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open_with_fs(Arc::new(StdFs), dir.path(), small_options(1024)).unwrap();
    stress(db, kind, name);
}

macro_rules! stress_tests {
    ($($name:ident: $kind:expr,)*) => {
        mod memfs {
            use super::*;
            $(#[test] fn $name() { on_memfs($kind, stringify!($name)); })*
        }
        mod stdfs {
            use super::*;
            $(#[test] fn $name() { on_stdfs($kind, stringify!($name)); })*
        }
    };
}

stress_tests! {
    single_writer_registers: Kind::Registers,
    batch_pairs_are_never_torn: Kind::Pairs,
    multi_writer_unique_values: Kind::Multi,
    multi_writer_with_deletes: Kind::MultiDelete,
}

// ---------------------------------------------------------------------------
// Negative controls: the checker must be able to fail
// ---------------------------------------------------------------------------

fn w(key: &str, val: Option<u64>, inv: u64, resp: u64) -> Event {
    Event::Write {
        key: key.into(),
        val,
        inv,
        resp,
    }
}

fn r(key: &str, res: Option<u64>, inv: u64, resp: u64) -> Event {
    Event::Read {
        key: key.into(),
        res,
        inv,
        resp,
    }
}

fn full_scan(items: &[(&str, u64)], inv: u64, resp: u64) -> Event {
    Event::Scan {
        lo: Vec::new(),
        hi: None,
        items: items.iter().map(|&(k, v)| (k.into(), v)).collect(),
        inv,
        resp,
    }
}

fn pair() -> Vec<(Vec<u8>, Vec<u8>)> {
    vec![(b"pa".to_vec(), b"pb".to_vec())]
}

#[test]
fn checker_accepts_a_legal_history() {
    let h = [
        w("k", Some(1), 1, 2),
        w("k", Some(2), 3, 10), // overlaps the reads below
        r("k", Some(1), 4, 5),  // old value is fine while write 2 is running
        r("k", Some(2), 6, 7),
        r("k", Some(2), 8, 9),
        w("pa", Some(7), 11, 12),
        w("pb", Some(7), 11, 12),
        full_scan(&[("k", 2), ("pa", 7), ("pb", 7)], 13, 14),
        r("pa", Some(7), 15, 16),
    ];
    assert_eq!(check(&h, &pair()), Vec::<String>::new());
}

#[test]
fn checker_flags_a_stale_read() {
    // Write 2 completed before the read began, yet the read returned 1.
    let h = [
        w("k", Some(1), 1, 2),
        w("k", Some(2), 3, 4),
        r("k", Some(1), 5, 6),
    ];
    let p = check(&h, &[]);
    assert!(p.iter().any(|m| m.contains("overwritten")), "{p:?}");
}

#[test]
fn checker_flags_a_missing_key() {
    // A completed put was not deleted, yet the read found nothing.
    let h = [w("k", Some(1), 1, 2), r("k", None, 3, 4)];
    assert!(!check(&h, &[]).is_empty());
    // And a scan that lacks it.
    let h = [w("k", Some(1), 1, 2), full_scan(&[], 3, 4)];
    assert!(!check(&h, &[]).is_empty());
}

#[test]
fn checker_flags_a_read_from_the_future() {
    let h = [r("k", Some(1), 1, 2), w("k", Some(1), 3, 4)];
    let p = check(&h, &[]);
    assert!(p.iter().any(|m| m.contains("after the read")), "{p:?}");
}

#[test]
fn checker_flags_non_monotonic_reads() {
    // Write 2 is still running, so each read alone is legal; going back to 1
    // after seeing 2 is not.
    let h = [
        w("k", Some(1), 1, 2),
        w("k", Some(2), 3, 100),
        r("k", Some(2), 5, 6),
        r("k", Some(1), 7, 8),
    ];
    let p = check(&h, &[]);
    assert!(p.iter().any(|m| m.contains("non-monotonic")), "{p:?}");
}

#[test]
fn checker_flags_a_torn_pair() {
    let h = [
        w("pa", Some(7), 1, 10),
        w("pb", Some(7), 1, 10),
        // Both keys are allowed to be absent or 7, but not one of each.
        full_scan(&[("pa", 7)], 3, 4),
    ];
    let p = check(&h, &pair());
    assert!(p.iter().any(|m| m.contains("torn pair")), "{p:?}");
}

#[test]
fn checker_flags_unsorted_scans_and_corruption() {
    let h = [
        w("a", Some(1), 1, 2),
        w("b", Some(2), 1, 2),
        full_scan(&[("b", 2), ("a", 1)], 3, 4),
    ];
    assert!(check(&h, &[]).iter().any(|m| m.contains("sorted")));
    let h = [full_scan(&[("a", 1), ("a", 1)], 3, 4)];
    assert!(!check(&h, &[]).is_empty());
    assert!(!check(&[Event::Corrupt("x".into())], &[]).is_empty());
}

#[test]
fn value_encoding_round_trips_and_detects_damage() {
    for id in [1u64, 39, 40, (3 << 40) | 12345] {
        let v = encode(id);
        assert_eq!(decode(&v), Ok(id));
        let mut bad = v.clone();
        *bad.last_mut().unwrap() ^= 1;
        if bad.len() > 8 {
            assert!(decode(&bad).is_err());
        }
    }
}
