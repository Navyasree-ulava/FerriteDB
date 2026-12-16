//! The public transaction API.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use ferrite_core::fs::{CrashMode, MemFs};
use proptest::collection::vec;
use proptest::prelude::*;

use crate::group_commit_tests::open_mem;
use crate::{Db, Durability, Options, Transaction};

fn open() -> Db {
    open_mem(&Arc::new(MemFs::new()), Options::default())
}

fn get(db: &Db, key: &str) -> Option<String> {
    db.get(key).unwrap().map(|v| String::from_utf8(v).unwrap())
}

fn tget(txn: &Transaction<'_>, key: &str) -> Option<String> {
    txn.get(key).unwrap().map(|v| String::from_utf8(v).unwrap())
}

fn scan_all(txn: &Transaction<'_>) -> Vec<(String, String)> {
    txn.scan::<&[u8]>(..)
        .unwrap()
        .map(|r| {
            let (k, v) = r.unwrap();
            (String::from_utf8(k).unwrap(), String::from_utf8(v).unwrap())
        })
        .collect()
}

fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    expected
        .iter()
        .map(|&(k, v)| (k.to_owned(), v.to_owned()))
        .collect()
}

#[test]
fn reads_its_own_writes() {
    let db = open();
    for k in ["a", "b", "c"] {
        db.put(k, "old").unwrap();
    }
    let mut txn = db.transaction();
    txn.put("b", "new");
    txn.delete("c");
    txn.put("d", "added");
    assert_eq!(tget(&txn, "a").as_deref(), Some("old"));
    assert_eq!(tget(&txn, "b").as_deref(), Some("new"));
    assert_eq!(tget(&txn, "c"), None);
    assert_eq!(tget(&txn, "d").as_deref(), Some("added"));
    assert_eq!(txn.get_for_update("b").unwrap(), Some(b"new".to_vec()));
    assert_eq!(
        scan_all(&txn),
        pairs(&[("a", "old"), ("b", "new"), ("d", "added")])
    );
    // Its snapshot does not see them, and neither does anyone else.
    assert_eq!(txn.snapshot().get("b").unwrap(), Some(b"old".to_vec()));
    assert_eq!(get(&db, "d"), None);
    txn.commit().unwrap();
    assert_eq!(get(&db, "b").as_deref(), Some("new"));
    assert_eq!(get(&db, "c"), None);
    assert_eq!(get(&db, "d").as_deref(), Some("added"));
}

#[test]
fn the_last_write_per_key_wins() {
    let db = open();
    let mut txn = db.transaction();
    txn.put("a", "1");
    txn.delete("a");
    txn.delete("b");
    txn.put("b", "2");
    txn.commit().unwrap();
    assert_eq!(get(&db, "a"), None);
    assert_eq!(get(&db, "b").as_deref(), Some("2"));
}

#[test]
fn rollback_leaves_nothing() {
    let db = open();
    db.put("k", "kept").unwrap();
    let mut txn = db.transaction();
    txn.put("k", "discarded");
    txn.put("new", "discarded");
    drop(txn);
    assert_eq!(get(&db, "k").as_deref(), Some("kept"));
    assert_eq!(get(&db, "new"), None);
    assert_eq!(db.inner.snapshots.summary().0, 0);
}

#[test]
fn does_not_see_writes_made_after_it_began() {
    let db = open();
    db.put("changed", "old").unwrap();
    db.put("deleted", "old").unwrap();
    let txn = db.transaction();
    db.put("changed", "new").unwrap();
    db.delete("deleted").unwrap();
    db.put("created", "new").unwrap();
    db.flush().unwrap();
    assert_eq!(tget(&txn, "changed").as_deref(), Some("old"));
    assert_eq!(tget(&txn, "deleted").as_deref(), Some("old"));
    assert_eq!(tget(&txn, "created"), None);
    assert_eq!(
        scan_all(&txn),
        pairs(&[("changed", "old"), ("deleted", "old")])
    );
}

#[test]
fn write_write_conflict() {
    let db = open();
    let mut first = db.transaction();
    let mut second = db.transaction();
    first.put("k", "first");
    second.put("k", "second");
    second.put("other", "second");
    first.commit().unwrap();
    assert!(second.commit().unwrap_err().is_conflict());
    assert_eq!(get(&db, "k").as_deref(), Some("first"));
    assert_eq!(get(&db, "other"), None);
}

#[test]
fn get_for_update_conflict() {
    let db = open();
    db.put("k", "v").unwrap();
    let mut txn = db.transaction();
    txn.get_for_update("k").unwrap();
    txn.put("result", "v");
    db.put("k", "changed").unwrap();
    assert!(txn.commit().unwrap_err().is_conflict());
    assert_eq!(get(&db, "result"), None);
}

#[test]
fn get_for_update_conflicts_on_a_key_that_was_absent() {
    let db = open();
    let mut txn = db.transaction();
    assert_eq!(txn.get_for_update("k").unwrap(), None);
    txn.put("result", "v");
    db.put("k", "created").unwrap();
    assert!(txn.commit().unwrap_err().is_conflict());
    assert_eq!(get(&db, "result"), None);
}

#[test]
fn a_transaction_that_only_read_for_update_is_validated() {
    let db = open();
    let mut txn = db.transaction();
    txn.get_for_update("k").unwrap();
    db.put("k", "created").unwrap();
    assert!(txn.commit().unwrap_err().is_conflict());
}

#[test]
fn plain_reads_are_not_checked() {
    let db = open();
    db.put("k", "v").unwrap();
    let mut txn = db.transaction();
    txn.get("k").unwrap();
    txn.scan::<&[u8]>(..).unwrap().for_each(|r| {
        r.unwrap();
    });
    txn.put("result", "v");
    db.put("k", "changed").unwrap();
    txn.commit().unwrap();
}

#[test]
fn no_conflict_on_disjoint_keys() {
    let db = open();
    let mut a = db.transaction();
    let mut b = db.transaction();
    a.get_for_update("a-read").unwrap();
    a.put("a", "a");
    b.get_for_update("b-read").unwrap();
    b.put("b", "b");
    a.commit().unwrap();
    b.commit().unwrap();
    assert_eq!(get(&db, "a").as_deref(), Some("a"));
    assert_eq!(get(&db, "b").as_deref(), Some("b"));
}

/// A commit that joined the queue would wait behind the writer blocked in its
/// WAL sync; this one has nothing to do, so it must return at once.
#[test]
fn an_empty_commit_does_not_join_the_queue() {
    let (_mem, gate, db) = crate::group_commit_tests::open_gated(Options::default());
    gate.arm();
    std::thread::scope(|s| {
        let writer = s.spawn(|| db.put("blocked", "v"));
        gate.wait_until_blocked();
        let txn = db.transaction();
        txn.get("k").unwrap();
        let (done, finished) = std::sync::mpsc::channel();
        let commit = s.spawn(move || done.send(txn.commit()).unwrap());
        let result = finished.recv_timeout(std::time::Duration::from_secs(10));
        // Released before asserting, so a failure does not hang the scope.
        gate.release();
        result.expect("the commit waited for the queue").unwrap();
        commit.join().unwrap();
        writer.join().unwrap().unwrap();
    });
}

fn both_go_off_call(for_update: bool) -> (Db, ferrite_core::Result<()>) {
    let db = open();
    db.put("alice", "on").unwrap();
    db.put("bob", "on").unwrap();
    let mut alice = db.transaction();
    let mut bob = db.transaction();
    for txn in [&mut alice, &mut bob] {
        for key in ["alice", "bob"] {
            let value = if for_update {
                txn.get_for_update(key)
            } else {
                txn.get(key)
            };
            assert_eq!(value.unwrap(), Some(b"on".to_vec()));
        }
    }
    alice.put("alice", "off");
    bob.put("bob", "off");
    alice.commit().unwrap();
    let second = bob.commit();
    (db, second)
}

#[test]
fn snapshot_isolation_allows_write_skew() {
    let (db, second) = both_go_off_call(false);
    second.unwrap();
    assert_eq!(get(&db, "alice").as_deref(), Some("off"));
    assert_eq!(get(&db, "bob").as_deref(), Some("off"));
}

#[test]
fn get_for_update_on_both_keys_prevents_write_skew() {
    let (db, second) = both_go_off_call(true);
    assert!(second.unwrap_err().is_conflict());
    assert_eq!(get(&db, "alice").as_deref(), Some("off"));
    assert_eq!(get(&db, "bob").as_deref(), Some("on"));
}

#[test]
fn a_sync_commit_survives_a_crash_and_a_conflicted_one_never_appears() {
    let fs = Arc::new(MemFs::new());
    let db = open_mem(&fs, Options::default());
    let mut winner = db.transaction();
    let mut loser = db.transaction();
    winner.put("k", "winner");
    winner.put("winner-only", "v");
    loser.put("k", "loser");
    loser.put("loser-only", "v");
    winner.commit_with(Durability::Sync).unwrap();
    assert!(
        loser
            .commit_with(Durability::Sync)
            .unwrap_err()
            .is_conflict()
    );
    fs.crash(CrashMode::DropUnsynced);
    drop(db);
    let db = open_mem(&fs, Options::default());
    assert_eq!(get(&db, "k").as_deref(), Some("winner"));
    assert_eq!(get(&db, "winner-only").as_deref(), Some("v"));
    assert_eq!(get(&db, "loser-only"), None);
}

#[test]
fn inverted_and_empty_ranges_yield_nothing() {
    let db = open();
    db.put("b", "v").unwrap();
    let mut txn = db.transaction();
    txn.put("c", "v");
    use Bound::{Excluded, Included, Unbounded};
    let ranges: [(Bound<&str>, Bound<&str>); 6] = [
        (Included("z"), Included("a")),
        (Included("z"), Excluded("a")),
        (Excluded("z"), Included("a")),
        (Excluded("b"), Excluded("b")),
        (Included("b"), Excluded("b")),
        (Excluded("b"), Included("b")),
    ];
    for range in ranges {
        assert_eq!(txn.scan::<&str>(range).unwrap().count(), 0, "{range:?}");
    }
    assert_eq!(
        txn.scan::<&str>((Unbounded, Included("b")))
            .unwrap()
            .count(),
        1
    );
    assert_eq!(txn.scan("c"..="c").unwrap().count(), 1);
}

/// `None` is a delete.
fn ops() -> impl Strategy<Value = Vec<(u8, Option<u8>)>> {
    vec(
        (0u8..12, proptest::option::weighted(0.7, any::<u8>())),
        0..40,
    )
}

fn bound() -> impl Strategy<Value = Bound<Vec<u8>>> {
    prop_oneof![
        Just(Bound::Unbounded),
        (0u8..13).prop_map(|k| Bound::Included(vec![k])),
        (0u8..13).prop_map(|k| Bound::Excluded(vec![k])),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn reads_match_a_model(
        flushed in ops(),
        in_memtable in ops(),
        own in ops(),
        later in ops(),
        ranges in vec((bound(), bound()), 1..12),
    ) {
        let db = open();
        let mut model = BTreeMap::new();
        let write = |ops: &[(u8, Option<u8>)]| {
            for &(k, v) in ops {
                match v {
                    Some(v) => db.put([k], [v]),
                    None => db.delete([k]),
                }
                .unwrap();
            }
        };
        let apply = |model: &mut BTreeMap<Vec<u8>, Vec<u8>>, ops: &[(u8, Option<u8>)]| {
            for &(k, v) in ops {
                match v {
                    Some(v) => model.insert(vec![k], vec![v]),
                    None => model.remove([k].as_slice()),
                };
            }
        };
        write(&flushed);
        db.flush().unwrap();
        write(&in_memtable);
        apply(&mut model, &flushed);
        apply(&mut model, &in_memtable);

        let mut txn = db.transaction();
        for &(k, v) in &own {
            match v {
                Some(v) => txn.put([k], [v]),
                None => txn.delete([k]),
            }
        }
        apply(&mut model, &own);
        write(&later);

        for k in 0u8..12 {
            prop_assert_eq!(txn.get([k]).unwrap(), model.get([k].as_slice()).cloned());
        }
        for range in ranges {
            // Filtered rather than `BTreeMap::range`, which panics on some.
            let expected: Vec<_> = model
                .iter()
                .filter(|(k, _)| std::ops::RangeBounds::contains(&range, *k))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let got: ferrite_core::Result<Vec<_>> = txn.scan(range.clone()).unwrap().collect();
            prop_assert_eq!(got.unwrap(), expected, "range {:?}", range);
        }
    }
}
