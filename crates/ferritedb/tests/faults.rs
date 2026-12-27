//! A disk that fails: every operation that changes the file system is made to
//! fail in turn, as an I/O error, a full disk or a half-done write, once or
//! from then on.
//!
//! Whatever fails, the database must keep serving the writes it acknowledged,
//! and must still hold them after being closed or losing power and reopened.
//! The one write that reported the failure may or may not have made it; a
//! write refused after that must leave no trace.

mod common;

use std::sync::Arc;

use common::{Model, contents, open, small_options};
use ferritedb::{CrashMode, Db, Fault, FaultKind, MemFs, Options, WriteBatch};

const STEPS: usize = 48;

fn options(blobs: bool) -> Options {
    let mut opts = small_options(512);
    if blobs {
        opts.blob_value_threshold = Some(16);
    }
    opts
}

/// The batch written at step `i`: two puts that must appear together and, now
/// and then, a delete.
fn batch(i: usize) -> WriteBatch {
    let mut b = WriteBatch::new();
    b.put(format!("a{i:03}"), format!("first value of step {i}"));
    b.put(format!("shared{}", i % 7), format!("step {i}"));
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

struct Outcome {
    /// Contents after every acknowledged write.
    acked: Model,
    /// The other contents a reopened database may have: `acked` plus the first
    /// write that failed.
    with_failed: Model,
}

impl Outcome {
    fn allows(&self, got: &Model) -> bool {
        *got == self.acked || *got == self.with_failed
    }
}

/// Runs every step, carrying on after errors, and checks what the still-open
/// database reads.
fn run_workload(fs: &Arc<MemFs>, blobs: bool, context: &str) -> Outcome {
    let mut out = Outcome {
        acked: Model::new(),
        with_failed: Model::new(),
    };
    let Ok(db) = open(fs, options(blobs)) else {
        return out;
    };
    let mut failed: Option<usize> = None;
    for i in 0..STEPS {
        match db.write(&batch(i)) {
            Ok(()) => {
                apply(&mut out.acked, &batch(i));
                apply(&mut out.with_failed, &batch(i));
            }
            Err(_) if failed.is_none() => {
                failed = Some(i);
                apply(&mut out.with_failed, &batch(i));
            }
            Err(_) => {}
        }
        // Reaches the flush path more often than the small buffer does alone.
        // Its failure shows in the writes that follow.
        if i % 16 == 15 {
            let _ = db.flush();
        }
    }
    let live = contents(&db).unwrap_or_else(|e| panic!("{context}: scan failed: {e}"));
    assert_eq!(live, out.acked, "{context}: open database");
    out
}

fn check_reopen(fs: &Arc<MemFs>, blobs: bool, out: &Outcome, context: &str) {
    let open_db = || -> Db {
        open(fs, options(blobs)).unwrap_or_else(|e| panic!("{context}: reopen failed: {e}"))
    };
    let db = open_db();
    let got = contents(&db).unwrap_or_else(|e| panic!("{context}: scan failed: {e}"));
    assert!(
        out.allows(&got),
        "{context}: reopened with {got:?}, acknowledged {:?}",
        out.acked
    );
    // It works again, and what it recovered stays recovered.
    db.put("after", "fault")
        .unwrap_or_else(|e| panic!("{context}: write after reopen: {e}"));
    drop(db);
    let mut again = contents(&open_db()).unwrap();
    assert_eq!(again.remove(&b"after"[..]).as_deref(), Some(&b"fault"[..]));
    assert_eq!(again, got, "{context}: second reopen");
}

/// How a run ends once the disk works again.
#[derive(Debug, Clone, Copy)]
enum End {
    Close,
    PowerLoss(CrashMode),
}

fn sweep(kind: FaultKind, blobs: bool) {
    let clean = Arc::new(MemFs::new());
    let all = run_workload(&clean, blobs, "no fault");
    assert_eq!(all.acked, all.with_failed, "nothing fails on a good disk");
    // Background threads make the count vary a little from run to run; a fault
    // point past the end of a run just lets it complete.
    let total = clean.operations();
    assert!(total > STEPS as u64 * 2, "only {total} operations");

    for after in 0..=total {
        for persistent in [false, true] {
            let fault = Fault {
                after,
                kind,
                persistent,
            };
            let ends = [
                End::Close,
                End::PowerLoss(CrashMode::DropUnsynced),
                End::PowerLoss(CrashMode::TornTail { seed: after }),
            ];
            // One ending per fault, rotating, so the sweep stays quick.
            let end = ends[(after % 3) as usize];
            let context = format!("{fault:?}, {end:?}, blobs={blobs}");
            let fs = Arc::new(MemFs::new());
            fs.inject(Some(fault));
            let out = run_workload(&fs, blobs, &context);
            fs.inject(None);
            if let End::PowerLoss(mode) = end {
                fs.crash(mode);
            }
            check_reopen(&fs, blobs, &out, &context);
        }
    }
}

#[test]
fn io_errors_lose_nothing() {
    sweep(FaultKind::Io, false);
}

#[test]
fn a_full_disk_loses_nothing() {
    sweep(FaultKind::NoSpace, false);
}

#[test]
fn half_done_writes_lose_nothing() {
    sweep(FaultKind::ShortWrite, false);
}

#[test]
fn faults_with_blob_files_lose_nothing() {
    for kind in [FaultKind::Io, FaultKind::NoSpace, FaultKind::ShortWrite] {
        sweep(kind, true);
    }
}

#[test]
fn a_fault_during_recovery_loses_nothing() {
    let fs = Arc::new(MemFs::new());
    let out = run_workload(&fs, false, "no fault");
    for after in 0..40 {
        for kind in [FaultKind::Io, FaultKind::NoSpace, FaultKind::ShortWrite] {
            fs.inject(Some(Fault {
                after,
                kind,
                persistent: true,
            }));
            // Opening may fail; it must not damage what is there.
            drop(open(&fs, options(false)));
            fs.inject(None);
            fs.crash(CrashMode::TornTail { seed: after });
            let context = format!("recovery fault {after}, {kind:?}");
            let db = open(&fs, options(false)).unwrap_or_else(|e| panic!("{context}: {e}"));
            assert_eq!(contents(&db).unwrap(), out.acked, "{context}");
        }
    }
}
