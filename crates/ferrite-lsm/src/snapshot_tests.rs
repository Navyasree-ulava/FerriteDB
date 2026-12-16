//! Snapshots: reads at a fixed sequence number, retention through
//! compaction, races with a compaction in progress, and the hot-key case.
//!
//! The controls set `compaction_ignores_snapshots`, which makes compaction
//! discard versions as if no snapshot existed, and check that the tests then
//! fail.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use ferrite_core::fs::{FileSystem, MemFs};

use crate::background_tests::{Paused, gated, open, triggers, wait_for};
use crate::{Db, Options, Snapshot};

fn key(i: usize) -> Vec<u8> {
    format!("key{i:05}").into_bytes()
}

fn value(i: usize, generation: usize) -> Vec<u8> {
    format!("value-{i}-gen{generation}-{}", "x".repeat(30)).into_bytes()
}

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn total_table_bytes(db: &Db) -> u64 {
    db.stats().levels.iter().map(|l| l.bytes).sum()
}

/// Checks point reads and a full scan through `snap` against `model`.
fn check_snapshot(snap: &Snapshot<'_>, model: &Model, keys: usize, name: &str) {
    for i in 0..keys {
        let k = key(i);
        assert_eq!(
            snap.get(&k).unwrap(),
            model.get(&k).cloned(),
            "{name}: {}",
            String::from_utf8_lossy(&k)
        );
    }
    let scanned: Model = snap
        .scan::<&[u8]>(..)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert!(
        scanned == *model,
        "{name}: the scan differs from point reads"
    );
}

#[test]
fn a_snapshot_ignores_later_writes() {
    let db = Db::open_with_fs(
        Arc::new(MemFs::new()) as Arc<dyn FileSystem>,
        "/db",
        Options::default(),
    )
    .unwrap();
    assert_eq!(db.stats().live_snapshots, 0);
    db.put("a", "1").unwrap();
    db.put("b", "1").unwrap();
    let snap = db.snapshot();
    db.put("a", "2").unwrap();
    db.delete("b").unwrap();
    db.put("c", "2").unwrap();

    assert_eq!(snap.get("a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(snap.get("b").unwrap(), Some(b"1".to_vec()));
    assert_eq!(snap.get("c").unwrap(), None);
    let scanned: Vec<_> = snap.scan::<&str>(..).unwrap().map(Result::unwrap).collect();
    assert_eq!(
        scanned,
        [
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"1".to_vec())
        ]
    );
    assert_eq!(db.get("a").unwrap(), Some(b"2".to_vec()));
    assert_eq!(db.get("b").unwrap(), None);

    let later = db.snapshot();
    assert!(later.sequence() > snap.sequence());
    let copy = snap.clone();
    assert_eq!(copy.sequence(), snap.sequence());
    let stats = db.stats();
    assert_eq!(stats.live_snapshots, 3);
    assert_eq!(stats.oldest_snapshot, Some(snap.sequence()));
    drop(snap);
    assert_eq!(
        db.stats().live_snapshots,
        2,
        "the clone is still registered"
    );
    assert_eq!(copy.get("a").unwrap(), Some(b"1".to_vec()));
    drop(copy);
    assert_eq!(db.stats().oldest_snapshot, Some(later.sequence()));
    drop(later);
    assert_eq!(db.stats().live_snapshots, 0);
    assert_eq!(db.stats().oldest_snapshot, None);
}

/// Every level but the bottom is over its limit whenever it holds anything,
/// so all data ends up in the bottom level, merged on the way.
fn sink_to_bottom() -> Options {
    Options {
        write_buffer_size: 4096,
        block_size: 256,
        level0_file_compaction_trigger: 2,
        max_bytes_for_level_base: 1,
        level_size_multiplier: 2,
        target_file_size: 2048,
        ..Options::default()
    }
}

fn write_generation(db: &Db, model: &mut Model, keys: usize, generation: usize) {
    for i in 0..keys {
        if generation == 2 && i % 5 == 0 {
            db.delete(key(i)).unwrap();
            model.remove(&key(i));
        } else {
            db.put(key(i), value(i, generation)).unwrap();
            model.insert(key(i), value(i, generation));
        }
    }
    db.flush().unwrap();
}

/// Snapshots taken before overwrites and deletes keep reading their values
/// after the data has been compacted down every level; once they are
/// dropped, the next compactions discard the old versions.
fn retention(ignore_snapshots: bool) {
    const KEYS: usize = 300;
    let fs = Arc::new(MemFs::new());
    let db = Db::open_with_fs(fs as Arc<dyn FileSystem>, "/db", sink_to_bottom()).unwrap();
    db.inner
        .compaction_ignores_snapshots
        .store(ignore_snapshots, Ordering::Relaxed);

    let mut model = Model::new();
    write_generation(&db, &mut model, KEYS, 1);
    db.wait_for_compactions().unwrap();
    let (s1, m1) = (db.snapshot(), model.clone());
    write_generation(&db, &mut model, KEYS, 2);
    let (s2, m2) = (db.snapshot(), model.clone());
    write_generation(&db, &mut model, KEYS, 3);
    db.wait_for_compactions().unwrap();

    let stats = db.stats();
    assert!(stats.levels[6].files > 0, "the data reached the bottom");
    let compacted: u64 = stats.levels[1..6].iter().map(|l| l.bytes_compacted).sum();
    assert!(compacted > 0, "levels below L0 were merged");
    check_snapshot(&s1, &m1, KEYS, "snapshot 1");
    check_snapshot(&s2, &m2, KEYS, "snapshot 2");
    let latest = db.snapshot();
    check_snapshot(&latest, &model, KEYS, "latest");
    drop(latest);
    for i in 0..KEYS {
        assert_eq!(db.get(key(i)).unwrap(), model.get(&key(i)).cloned());
    }

    let held = total_table_bytes(&db);
    drop((s1, s2));
    assert_eq!(db.stats().live_snapshots, 0);
    // Rewriting every key merges every bottom file once more.
    write_generation(&db, &mut model, KEYS, 4);
    db.wait_for_compactions().unwrap();
    let released = total_table_bytes(&db);
    assert!(
        released * 2 < held,
        "old versions were not discarded: {released} bytes after, {held} while held"
    );
    let latest = db.snapshot();
    check_snapshot(&latest, &model, KEYS, "after release");
}

#[test]
fn snapshots_keep_their_versions_through_compaction() {
    retention(false);
}

/// Control: with compaction ignoring snapshots the retention test fails.
#[test]
#[should_panic(expected = "snapshot 1")]
fn retention_fails_when_compaction_ignores_snapshots() {
    retention(true);
}

/// Where the snapshot is taken relative to the compaction that merges the
/// old versions of `k`.
#[derive(Clone, Copy, Debug)]
enum Race {
    /// While a compaction picked before it holds its first output write.
    DuringCompaction,
    /// Before the compaction is picked.
    BeforePick,
}

/// Takes a snapshot, overwrites `k` and lets the compactions run; the
/// snapshot must still read the version it saw.
fn race(when: Race, ignore_snapshots: bool) {
    let (_mem, gate, fs) = gated();
    // Every flush is a compaction; memtables switch only on `flush`.
    let db = open(
        &fs,
        Options {
            write_buffer_size: 64 << 10,
            ..triggers(1, 4, 4)
        },
    );
    db.inner
        .compaction_ignores_snapshots
        .store(ignore_snapshots, Ordering::Relaxed);
    let paused = Paused::new(&db);
    db.put("k", "old1").unwrap();
    db.flush().unwrap();
    db.put("k", "old2").unwrap();
    db.flush().unwrap();
    assert_eq!(db.level_file_counts()[0], 2);

    let snap = match when {
        Race::DuringCompaction => {
            // The compaction of both L0 files is picked, with the snapshot
            // not yet taken, and holds its output.
            gate.arm_append();
            drop(paused);
            gate.wait_until_blocked();
            let snap = db.snapshot();
            db.put("k", "new").unwrap();
            gate.release();
            snap
        }
        Race::BeforePick => {
            let snap = db.snapshot();
            db.put("k", "new").unwrap();
            // The compaction of both L0 files is picked with the snapshot
            // registered, and finishes before the overwrite is flushed.
            drop(paused);
            db.wait_for_compactions().unwrap();
            snap
        }
    };
    // The overwrite goes to L0 and is merged with the old versions.
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();
    assert_eq!(db.level_file_counts()[0], 0);
    assert!(db.stats().levels[1].bytes_compacted > 0);

    assert_eq!(db.get("k").unwrap(), Some(b"new".to_vec()));
    assert_eq!(
        snap.get("k").unwrap(),
        Some(b"old2".to_vec()),
        "{when:?}: the snapshot lost its version"
    );
    let scanned: Vec<_> = snap.scan::<&str>(..).unwrap().map(Result::unwrap).collect();
    assert_eq!(scanned, [(b"k".to_vec(), b"old2".to_vec())]);
}

#[test]
fn a_snapshot_taken_during_a_compaction_keeps_its_version() {
    race(Race::DuringCompaction, false);
}

#[test]
fn a_snapshot_taken_before_the_pick_keeps_its_version() {
    race(Race::BeforePick, false);
}

#[test]
#[should_panic(expected = "the snapshot lost its version")]
fn race_during_compaction_fails_when_compaction_ignores_snapshots() {
    race(Race::DuringCompaction, true);
}

#[test]
#[should_panic(expected = "the snapshot lost its version")]
fn race_before_pick_fails_when_compaction_ignores_snapshots() {
    race(Race::BeforePick, true);
}

/// An iterator holds its SuperVersion, so it keeps reading as of the
/// snapshot after the snapshot is dropped and its versions are compacted
/// away.
#[test]
fn an_iterator_outlives_its_snapshot() {
    const KEYS: usize = 200;
    let fs = Arc::new(MemFs::new());
    let db = Db::open_with_fs(fs as Arc<dyn FileSystem>, "/db", sink_to_bottom()).unwrap();
    let mut model = Model::new();
    write_generation(&db, &mut model, KEYS, 1);
    db.wait_for_compactions().unwrap();
    let snap = db.snapshot();
    let iter = snap.scan::<&[u8]>(..).unwrap();
    drop(snap);
    let old = model.clone();
    write_generation(&db, &mut model, KEYS, 3);
    db.wait_for_compactions().unwrap();
    db.inner.remove_obsolete_files().unwrap();
    let scanned: Model = iter.map(Result::unwrap).collect();
    assert!(scanned == old, "the iterator lost its snapshot's versions");
    for i in 0..KEYS {
        assert_eq!(db.get(key(i)).unwrap(), Some(value(i, 3)));
    }
}

/// One key overwritten many times under an open snapshot: all its versions
/// stay in one file, far over every level's limit. Compaction must still
/// settle (each compaction moves data one level down, and the bottom level
/// is never picked), so writers are not stopped for ever and
/// `wait_for_compactions` returns.
#[test]
fn a_hot_key_under_a_snapshot_does_not_stall_compaction() {
    const WRITES: usize = 1000;
    let fs = Arc::new(MemFs::new());
    let opts = Options {
        write_buffer_size: 4096,
        block_size: 256,
        level0_file_compaction_trigger: 2,
        level0_slowdown_writes_trigger: 3,
        level0_stop_writes_trigger: 4,
        max_bytes_for_level_base: 1024,
        level_size_multiplier: 2,
        target_file_size: 1024,
        ..Options::default()
    };
    let db = Arc::new(Db::open_with_fs(fs as Arc<dyn FileSystem>, "/db", opts).unwrap());
    db.put("hot", "v0").unwrap();
    for i in 0..50 {
        db.put(key(i), value(i, 0)).unwrap();
    }
    let snap = db.snapshot();

    // Detached threads, so a hang fails the test instead of blocking it.
    let writer = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || {
            for i in 1..=WRITES {
                db.put("hot", format!("v{i}-{}", "y".repeat(100))).unwrap();
                if i % 10 == 0 {
                    db.put(key(i % 50), value(i % 50, i)).unwrap();
                }
            }
            db.flush().unwrap();
        })
    };
    wait_for("the writer", || writer.is_finished());
    writer.join().unwrap();
    let waiter = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || db.wait_for_compactions())
    };
    wait_for("compactions to settle", || waiter.is_finished());
    waiter.join().unwrap().unwrap();

    // Idle: nothing is being rewritten over and over.
    let before = db.stats();
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(db.stats(), before, "the compaction thread kept working");
    assert!(
        before.levels[6].bytes > 100_000,
        "the retained versions sank to the bottom: {:?}",
        before.levels
    );
    assert_eq!(snap.get("hot").unwrap(), Some(b"v0".to_vec()));
    let newest = format!("v{WRITES}-{}", "y".repeat(100)).into_bytes();
    assert_eq!(db.get("hot").unwrap(), Some(newest));
    drop(snap);
}
