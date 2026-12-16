//! Conflict validation in the write queue: a transactional write commits
//! only if nothing it wrote or read for update changed after its snapshot,
//! counting writes of earlier members of its own group.
//!
//! The groups are formed with the gated WAL from `group_commit_tests`: a
//! plain write blocks in its sync while the members queue behind it one at
//! a time, so they commit as one group, in a known order, led by the first.
//! Every test runs with `concurrent_memtable_writes` on and off.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use ferrite_core::fs::{CrashMode, FileSystem, MemFs};
use ferrite_core::{Error, Result};

use crate::group_commit_tests::{DIR, Gate, open_gated, open_mem, wait_for, wal_records};
use crate::{Db, Durability, Options, Snapshot, WriteBatch};

fn opts(concurrent: bool) -> Options {
    Options {
        concurrent_memtable_writes: concurrent,
        ..Options::default()
    }
}

/// One write in a test group.
struct Member<'a> {
    batch: WriteBatch,
    /// For a transactional write: its snapshot and the keys it read for
    /// update.
    txn: Option<(&'a Snapshot<'a>, Vec<Vec<u8>>)>,
}

impl Member<'_> {
    fn commit(self, db: &Db) -> Result<()> {
        match self.txn {
            None => db.write_with(&self.batch, Durability::Sync),
            Some((snap, reads)) => db.write_checked(&self.batch, Durability::Sync, snap, reads),
        }
    }
}

fn batch(writes: &[(&str, &str)]) -> WriteBatch {
    let mut b = WriteBatch::new();
    for (k, v) in writes {
        b.put(k, v);
    }
    b
}

fn plain(key: &str, value: &str) -> Member<'static> {
    Member {
        batch: batch(&[(key, value)]),
        txn: None,
    }
}

fn txn<'a>(snap: &'a Snapshot<'a>, key: &str, value: &str) -> Member<'a> {
    txn_with(snap, &[(key, value)], &[])
}

fn txn_with<'a>(snap: &'a Snapshot<'a>, writes: &[(&str, &str)], reads: &[&str]) -> Member<'a> {
    Member {
        batch: batch(writes),
        txn: Some((snap, reads.iter().map(|r| r.as_bytes().to_vec()).collect())),
    }
}

/// Commits `members` as one group behind a blocked plain write of
/// "leader", running `before_release` just before the block is lifted.
/// Returns each member's result; a member that panicked gives `Err`.
fn run_group_then(
    db: &Db,
    gate: &Gate,
    members: Vec<Member<'_>>,
    before_release: impl FnOnce(),
) -> Vec<std::thread::Result<Result<()>>> {
    gate.arm();
    std::thread::scope(|s| {
        let leader = s.spawn(|| db.write_with(&batch(&[("leader", "v")]), Durability::Sync));
        gate.wait_until_blocked();
        let handles: Vec<_> = members
            .into_iter()
            .enumerate()
            .map(|(i, m)| {
                let h = s.spawn(move || m.commit(db));
                wait_for("the member to queue", || db.inner.queue_len() == i + 2);
                h
            })
            .collect();
        before_release();
        gate.release();
        leader.join().unwrap().unwrap();
        handles.into_iter().map(|h| h.join()).collect()
    })
}

fn run_group(db: &Db, gate: &Gate, members: Vec<Member<'_>>) -> Vec<Result<()>> {
    run_group_then(db, gate, members, || {})
        .into_iter()
        .map(|r| r.expect("no member panics"))
        .collect()
}

fn is_conflict(r: &Result<()>) -> bool {
    r.as_ref().is_err_and(Error::is_conflict)
}

fn keys(b: &WriteBatch) -> Vec<String> {
    b.iter()
        .map(|e| match e {
            crate::BatchEntry::Put { key, .. } | crate::BatchEntry::Delete { key } => {
                String::from_utf8(key.to_vec()).unwrap()
            }
        })
        .collect()
}

fn get(db: &Db, key: &str) -> Option<String> {
    db.get(key).unwrap().map(|v| String::from_utf8(v).unwrap())
}

fn visible(db: &Db) -> u64 {
    db.inner.super_version().1.get()
}

fn concurrent_groups(db: &Db) -> usize {
    db.inner.concurrent_groups.load(Ordering::SeqCst)
}

/// Txn A and txn B (same snapshot) both write `k`, plain C writes `c`, in
/// one group: A wins, B conflicts, C commits; one sync and one record for
/// the group, holding only A and C, numbered without a gap.
fn first_committer_wins_in_one_group(concurrent: bool) -> Arc<MemFs> {
    let (mem, gate, db) = open_gated(opts(concurrent));
    let snap = db.snapshot();
    let results = run_group(
        &db,
        &gate,
        vec![
            txn(&snap, "k", "a"),
            txn_with(&snap, &[("k", "b"), ("b-only", "b")], &[]),
            plain("c", "c"),
        ],
    );
    assert!(results[0].is_ok(), "{results:?}");
    assert!(
        is_conflict(&results[1]),
        "same-group conflict missed: {results:?}"
    );
    assert!(results[2].is_ok(), "{results:?}");

    assert_eq!(gate.syncs(), 2, "the leader's sync and the group's");
    let records = wal_records(&mem);
    assert_eq!(records.len(), 2);
    assert_eq!(records[1].sequence().get(), 2);
    assert_eq!(keys(&records[1]), ["k", "c"]);
    assert_eq!(visible(&db), 3, "the last accepted write");
    assert_eq!(concurrent_groups(&db), usize::from(concurrent));
    assert_eq!(get(&db, "k").as_deref(), Some("a"));
    assert_eq!(get(&db, "b-only"), None);
    assert_eq!(get(&db, "c").as_deref(), Some("c"));
    drop(snap);
    drop(db);
    mem
}

#[test]
fn first_committer_wins_within_a_group() {
    for concurrent in [true, false] {
        first_committer_wins_in_one_group(concurrent);
    }
}

#[test]
fn rejected_writes_never_come_back() {
    for concurrent in [true, false] {
        let mem = first_committer_wins_in_one_group(concurrent);
        let check = |db: &Db| {
            assert_eq!(get(db, "k").as_deref(), Some("a"));
            assert_eq!(get(db, "b-only"), None);
            assert_eq!(get(db, "c").as_deref(), Some("c"));
            assert_eq!(visible(db), 3);
        };
        // A clean reopen replays the WAL...
        check(&open_mem(&mem, opts(concurrent)));
        // ...and so does one after a crash.
        mem.crash(CrashMode::DropUnsynced);
        check(&open_mem(&mem, opts(concurrent)));
    }
}

fn plain_write_before_a_txn_in_the_group(concurrent: bool) {
    let (mem, gate, db) = open_gated(opts(concurrent));
    let snap = db.snapshot();
    let results = run_group(&db, &gate, vec![plain("k", "p"), txn(&snap, "k", "t")]);
    assert!(results[0].is_ok(), "{results:?}");
    assert!(
        is_conflict(&results[1]),
        "same-group conflict missed: {results:?}"
    );
    assert_eq!(keys(wal_records(&mem).last().unwrap()), ["k"]);
    assert_eq!(get(&db, "k").as_deref(), Some("p"));
}

#[test]
fn a_plain_write_earlier_in_the_group_rejects_a_txn() {
    for concurrent in [true, false] {
        plain_write_before_a_txn_in_the_group(concurrent);
    }
}

#[test]
fn a_plain_write_later_in_the_group_does_not_reject_a_txn() {
    for concurrent in [true, false] {
        let (mem, gate, db) = open_gated(opts(concurrent));
        let snap = db.snapshot();
        let results = run_group(&db, &gate, vec![txn(&snap, "k", "t"), plain("k", "p")]);
        assert!(results.iter().all(Result::is_ok), "{results:?}");
        assert_eq!(keys(wal_records(&mem).last().unwrap()), ["k", "k"]);
        assert_eq!(get(&db, "k").as_deref(), Some("p"), "the later write wins");
        assert_eq!(concurrent_groups(&db), usize::from(concurrent));
    }
}

#[test]
fn a_rejected_leader_still_commits_its_followers() {
    for concurrent in [true, false] {
        let (mem, gate, db) = open_gated(opts(concurrent));
        let snap = db.snapshot();
        db.put("k", "newer").unwrap();
        let syncs = gate.syncs();
        let results = run_group(
            &db,
            &gate,
            vec![txn(&snap, "k", "t"), plain("a", "a"), plain("b", "b")],
        );
        assert!(is_conflict(&results[0]), "{results:?}");
        assert!(results[1..].iter().all(Result::is_ok), "{results:?}");
        assert_eq!(gate.syncs(), syncs + 2);
        let records = wal_records(&mem);
        let last = records.last().unwrap();
        assert_eq!(keys(last), ["a", "b"]);
        // "k" was 1, "leader" 2: the group starts right after.
        assert_eq!(last.sequence().get(), 3);
        assert_eq!(visible(&db), 4);
        assert_eq!(concurrent_groups(&db), usize::from(concurrent));
        assert_eq!(get(&db, "k").as_deref(), Some("newer"));
        assert_eq!(get(&db, "a").as_deref(), Some("a"));
    }
}

#[test]
fn a_group_of_rejected_members_writes_nothing() {
    for concurrent in [true, false] {
        let (mem, gate, db) = open_gated(opts(concurrent));
        let snap = db.snapshot();
        db.put("k", "newer").unwrap();
        let syncs = gate.syncs();
        let records = wal_records(&mem).len();
        let results = run_group(
            &db,
            &gate,
            vec![txn(&snap, "k", "x"), txn_with(&snap, &[("j", "y")], &["k"])],
        );
        assert!(results.iter().all(is_conflict), "{results:?}");
        assert_eq!(gate.syncs(), syncs + 1, "only the blocked leader synced");
        assert_eq!(wal_records(&mem).len(), records + 1);
        assert_eq!(visible(&db), 2, "no sequence number used");
        assert_eq!(get(&db, "j"), None);
        // The next write takes the next number.
        db.put("after", "v").unwrap();
        assert_eq!(visible(&db), 3);
    }
}

/// A transaction that only read for update writes nothing, whether it is
/// accepted or not, and takes no sequence number.
#[test]
fn a_read_only_member_is_validated_but_writes_nothing() {
    for concurrent in [true, false] {
        let (mem, gate, db) = open_gated(opts(concurrent));
        let snap = db.snapshot();
        db.put("k", "newer").unwrap();
        let records = wal_records(&mem).len();
        let results = run_group(
            &db,
            &gate,
            vec![
                txn_with(&snap, &[], &["x"]),
                txn_with(&snap, &[], &["k"]),
                txn(&snap, "k", "t"),
            ],
        );
        assert!(results[0].is_ok(), "{results:?}");
        assert!(is_conflict(&results[1]), "{results:?}");
        assert!(is_conflict(&results[2]), "{results:?}");
        assert_eq!(wal_records(&mem).len(), records + 1);
        assert_eq!(visible(&db), 2);

        // Behind a plain write of the key it read, in the same group.
        let snap = db.snapshot();
        let results = run_group(
            &db,
            &gate,
            vec![plain("r", "p"), txn_with(&snap, &[], &["r"])],
        );
        assert!(results[0].is_ok(), "{results:?}");
        assert!(is_conflict(&results[1]), "{results:?}");
    }
}

#[test]
fn writes_of_earlier_groups_conflict_only_after_the_snapshot() {
    for concurrent in [true, false] {
        let (_mem, _gate, db) = open_gated(opts(concurrent));
        let write =
            |snap: &Snapshot<'_>, w: &[(&str, &str)], r: &[&str]| txn_with(snap, w, r).commit(&db);
        db.put("k", "1").unwrap();
        let snap = db.snapshot();
        // Written at or before the snapshot: no conflict.
        write(&snap, &[("k", "2")], &[]).unwrap();
        // The write just made is newer than the snapshot.
        assert!(is_conflict(&write(&snap, &[("k", "3")], &[])));
        assert_eq!(get(&db, "k").as_deref(), Some("2"));

        // A key read for update conflicts the same way; one never written
        // does not.
        let snap = db.snapshot();
        db.put("r", "changed").unwrap();
        assert!(is_conflict(&write(&snap, &[("w", "v")], &["r"])));
        assert_eq!(get(&db, "w"), None);
        write(&snap, &[("w", "v")], &["unwritten"]).unwrap();
        assert_eq!(get(&db, "w").as_deref(), Some("v"));

        // A delete is a write.
        let snap = db.snapshot();
        db.delete("k").unwrap();
        assert!(is_conflict(&write(&snap, &[("k", "4")], &[])));
    }
}

#[test]
fn a_snapshot_of_another_database_is_refused() {
    let (_m1, _g1, db) = open_gated(Options::default());
    let (_m2, _g2, other) = open_gated(Options::default());
    let snap = other.snapshot();
    let e = db
        .write_checked(&batch(&[("k", "v")]), Durability::Sync, &snap, Vec::new())
        .unwrap_err();
    assert!(matches!(e, Error::InvalidArgument(_)), "{e:?}");
}

/// Every level but the bottom is over its limit whenever it holds anything,
/// so all data ends up in the bottom level.
fn sink_to_bottom(concurrent: bool) -> Options {
    Options {
        write_buffer_size: 4096,
        block_size: 256,
        level0_file_compaction_trigger: 2,
        max_bytes_for_level_base: 1,
        level_size_multiplier: 2,
        target_file_size: 2048,
        ..opts(concurrent)
    }
}

/// A delete after the snapshot, compacted down to the bottom level, must
/// survive there while the snapshot is registered, or the conflict is lost.
fn delete_compacted_to_the_bottom(concurrent: bool, ignore_snapshots: bool) {
    let fs = Arc::new(MemFs::new());
    let db = Db::open_with_fs(
        Arc::clone(&fs) as Arc<dyn FileSystem>,
        DIR,
        sink_to_bottom(concurrent),
    )
    .unwrap();
    db.inner
        .compaction_ignores_snapshots
        .store(ignore_snapshots, Ordering::SeqCst);
    db.put("k", "v").unwrap();
    db.put("other", "v").unwrap();
    db.flush().unwrap();
    let snap = db.snapshot();
    db.delete("k").unwrap();
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();
    let counts = db.level_file_counts();
    assert!(counts[..6].iter().all(|&n| n == 0), "{counts:?}");
    assert!(counts[6] > 0, "{counts:?}");

    let r = txn(&snap, "k", "x").commit(&db);
    assert!(
        is_conflict(&r),
        "a delete after the snapshot was missed: {r:?}"
    );
    assert_eq!(get(&db, "k"), None);
}

#[test]
fn a_delete_compacted_to_the_bottom_still_conflicts() {
    for concurrent in [true, false] {
        delete_compacted_to_the_bottom(concurrent, false);
    }
}

#[test]
fn a_read_error_fails_only_that_member() {
    for concurrent in [true, false] {
        let (_mem, gate, db) = open_gated(opts(concurrent));
        let snap = db.snapshot();
        let results = run_group_then(
            &db,
            &gate,
            vec![plain("a", "a"), txn(&snap, "k", "t"), plain("b", "b")],
            || db.inner.fail_conflict_reads.store(true, Ordering::SeqCst),
        );
        let results: Vec<_> = results.into_iter().map(Result::unwrap).collect();
        db.inner.fail_conflict_reads.store(false, Ordering::SeqCst);
        assert!(results[0].is_ok() && results[2].is_ok(), "{results:?}");
        let e = results[1].as_ref().unwrap_err();
        assert!(e.to_string().contains("injected"), "{e}");
        assert_eq!(get(&db, "k"), None);
        // Not a background error: writes go on.
        db.put("later", "v").unwrap();
        txn(&snap, "k", "t").commit(&db).unwrap();
    }
}

#[test]
fn a_rejected_member_keeps_its_conflict_when_the_leader_panics() {
    for concurrent in [true, false] {
        let (_mem, gate, db) = open_gated(opts(concurrent));
        let snap = db.snapshot();
        db.put("k", "newer").unwrap();
        let results = run_group_then(
            &db,
            &gate,
            vec![plain("a", "a"), txn(&snap, "k", "t"), plain("b", "b")],
            || gate.panic_from_now_on(),
        );
        // The leader panicked in its WAL sync, after validation.
        assert!(results[0].is_err());
        let txn = results[1].as_ref().unwrap();
        assert!(is_conflict(txn), "{txn:?}");
        let b = results[2].as_ref().unwrap().as_ref().unwrap_err();
        assert!(b.to_string().contains("panicked"), "{b}");
        assert_eq!(db.inner.queue_len(), 0);
        assert!(db.put("later", "v").is_err());
    }
}

// Negative controls: each must fail, which shows the test above it can.

#[test]
#[should_panic(expected = "same-group conflict missed")]
fn control_skipping_the_same_group_check_misses_a_txn_conflict() {
    let (_mem, gate, db) = open_gated(opts(true));
    db.inner.skip_same_group_check.store(true, Ordering::SeqCst);
    let snap = db.snapshot();
    let results = run_group(&db, &gate, vec![txn(&snap, "k", "a"), txn(&snap, "k", "b")]);
    assert!(results[0].is_ok(), "{results:?}");
    assert!(
        is_conflict(&results[1]),
        "same-group conflict missed: {results:?}"
    );
}

#[test]
#[should_panic(expected = "same-group conflict missed")]
fn control_skipping_the_same_group_check_misses_a_plain_write() {
    let (_mem, gate, db) = open_gated(opts(false));
    db.inner.skip_same_group_check.store(true, Ordering::SeqCst);
    // The rest is `plain_write_before_a_txn_in_the_group`.
    let snap = db.snapshot();
    let results = run_group(&db, &gate, vec![plain("k", "p"), txn(&snap, "k", "t")]);
    assert!(
        is_conflict(&results[1]),
        "same-group conflict missed: {results:?}"
    );
}

#[test]
#[should_panic(expected = "a delete after the snapshot was missed")]
fn control_dropping_the_tombstone_misses_the_conflict() {
    delete_compacted_to_the_bottom(true, true);
}
