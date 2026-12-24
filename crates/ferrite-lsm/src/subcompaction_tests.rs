//! Compactions split into parallel key ranges (`docs/SUBCOMPACTION.md`):
//! the same contents as without splitting, and all or nothing on failure.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use ferrite_core::fs::{FileSystem, MemFs};

use crate::background_tests::{Gate, TableGateFs, gated, open, table_names, wait_for};
use crate::blob_tests::{blob_files_on_disk, check_garbage, check_refs, live_blob_files};
use crate::{Db, Options, Snapshot};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

/// Small tables, so that every L0 compaction has enough input to split.
fn opts(max_subcompactions: usize, blobs: bool) -> Options {
    Options {
        write_buffer_size: 16 << 10,
        block_size: 256,
        level0_file_compaction_trigger: 2,
        max_bytes_for_level_base: 16 << 10,
        level_size_multiplier: 2,
        target_file_size: 2048,
        max_subcompactions,
        blob_value_threshold: blobs.then_some(40),
        blob_gc_age_cutoff: 0.5,
        ..Options::default()
    }
}

fn key(i: usize) -> Vec<u8> {
    format!("key{i:05}").into_bytes()
}

fn check(db: &Db, model: &Model, keys: usize) {
    let all: Model = db.scan::<&[u8]>(..).unwrap().map(Result::unwrap).collect();
    assert_eq!(&all, model);
    let (from, to) = (key(keys / 3), key(keys / 2));
    let part: Model = db
        .scan(from.as_slice()..to.as_slice())
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert!(part.iter().eq(model.range(from..to)));
    for i in 0..keys {
        assert_eq!(db.get(key(i)).unwrap().as_ref(), model.get(&key(i)));
    }
}

fn check_snapshot(snapshot: &Snapshot<'_>, model: &Model, keys: usize) {
    let all: Model = snapshot
        .scan::<&[u8]>(..)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(&all, model);
    for i in 0..keys {
        assert_eq!(snapshot.get(key(i)).unwrap().as_ref(), model.get(&key(i)));
    }
}

fn check_files(db: &Db, fs: &MemFs) {
    check_refs(db);
    check_garbage(db);
    db.inner.remove_obsolete_files().unwrap();
    assert_eq!(table_names(fs).len(), db.num_table_files());
    assert_eq!(blob_files_on_disk(fs), live_blob_files(db));
}

const KEYS: usize = 700;

/// Overwrites, deletes and a hot key, with snapshots taken along the way and
/// checked after later compactions, then a reopen.
fn workload(max_subcompactions: usize, blobs: bool) -> Model {
    let fs = Arc::new(MemFs::new());
    let options = opts(max_subcompactions, blobs);
    let open = || Db::open_with_fs(fs.clone() as Arc<dyn FileSystem>, "/db", options.clone());
    let db = open().unwrap();
    let mut model = Model::new();
    let mut snapshots = Vec::new();
    for round in 0..12usize {
        for n in 0..KEYS {
            // A scattered order; about a third of the keys per round.
            let i = (n * 7919 + round) % KEYS;
            if !(i + round).is_multiple_of(3) {
                continue;
            }
            if (i + round).is_multiple_of(7) {
                db.delete(key(i)).unwrap();
                model.remove(&key(i));
            } else {
                let v = vec![b'a' + round as u8; 10 + (i * 13 + round) % 80];
                db.put(key(i), &v).unwrap();
                model.insert(key(i), v);
            }
            let hot = format!("{round}-{n}-{}", "h".repeat(40)).into_bytes();
            db.put(key(KEYS / 2), &hot).unwrap();
            model.insert(key(KEYS / 2), hot);
        }
        db.flush().unwrap();
        db.wait_for_compactions().unwrap();
        if round % 3 == 1 {
            snapshots.push((db.snapshot(), model.clone()));
        }
        if round == 8 {
            snapshots.remove(0);
        }
        for (snapshot, then) in &snapshots {
            check_snapshot(snapshot, then, KEYS);
        }
    }
    check(&db, &model, KEYS);
    check_files(&db, &fs);
    let stats = db.stats();
    assert_eq!(stats.subcompactions > 0, max_subcompactions > 1);
    assert_eq!(stats.blob_bytes_relocated > 0, blobs, "{stats:?}");
    drop(snapshots);
    drop(db);

    let db = open().unwrap();
    check(&db, &model, KEYS);
    db.wait_for_compactions().unwrap();
    check_files(&db, &fs);
    check(&db, &model, KEYS);
    model
}

#[test]
fn split_compactions_read_the_same_as_whole_ones() {
    for blobs in [false, true] {
        assert_eq!(workload(4, blobs), workload(1, blobs), "blobs {blobs}");
    }
}

/// Five overlapping L0 tables, compacted by nobody yet.
fn five_level0_files(blobs: bool) -> (Arc<MemFs>, Arc<Gate>, Arc<TableGateFs>, Model) {
    let (mem, gate, fs) = gated();
    let lazy = Options {
        level0_file_compaction_trigger: 1000,
        level0_slowdown_writes_trigger: usize::MAX,
        level0_stop_writes_trigger: usize::MAX,
        write_buffer_size: 1 << 20,
        ..opts(1, blobs)
    };
    let db = open(&fs, lazy);
    let mut model = Model::new();
    for t in 0..5usize {
        for i in (t..KEYS).step_by(2) {
            let v = vec![b'a' + t as u8; 60];
            db.put(key(i), &v).unwrap();
            model.insert(key(i), v);
        }
        db.flush().unwrap();
    }
    assert_eq!(db.level_file_counts()[0], 5);
    drop(db);
    (mem, gate, fs, model)
}

/// One compaction, L0 to L1, in four ranges.
fn split_once(blobs: bool) -> Options {
    Options {
        max_bytes_for_level_base: 1 << 30,
        write_buffer_size: 1 << 20,
        target_file_size: 8 << 10,
        blob_gc_age_cutoff: 1.0,
        blob_gc_force_threshold: 1.0,
        ..opts(4, blobs)
    }
}

/// Whichever table of whichever range fails, before or after other ranges
/// have finished, nothing is installed and no output is left behind.
#[test]
fn one_failing_range_installs_nothing() {
    for blobs in [false, true] {
        let mut failures = 0;
        for nth in 1.. {
            let (mem, gate, fs, model) = five_level0_files(blobs);
            let tables = table_names(&mem);
            let blob_files = blob_files_on_disk(mem.as_ref());
            // The WAL is empty, so the first table sync is a compaction's.
            gate.fail_nth_sync(nth, false);
            let db = open(&fs, split_once(blobs));
            let result = db.wait_for_compactions();
            if result.is_ok() {
                assert_eq!(db.stats().subcompactions, 4);
                assert_eq!(db.level_file_counts()[0], 0);
                break;
            }
            failures += 1;
            let e = result.unwrap_err().to_string();
            assert!(e.contains("injected table sync error"), "{e}");
            assert_eq!(db.level_file_counts()[..2], [5, 0], "sync {nth}");
            assert_eq!(table_names(&mem), tables, "sync {nth}");
            assert_eq!(blob_files_on_disk(mem.as_ref()), blob_files, "sync {nth}");
            assert_eq!(db.stats().subcompactions, 0);
            check(&db, &model, KEYS);
            drop(db);

            gate.fail_nth_sync(0, false);
            let db = open(&fs, split_once(blobs));
            db.wait_for_compactions().unwrap();
            assert_eq!(db.level_file_counts()[0], 0);
            check(&db, &model, KEYS);
            check_files(&db, &mem);
        }
        assert!(failures >= 4, "one table per range at least: {failures}");
    }
}

#[test]
fn a_panicking_range_fails_the_database_without_hanging() {
    let (_mem, gate, fs, model) = five_level0_files(false);
    gate.fail_nth_sync(2, true);
    let db = open(&fs, split_once(false));
    let e = db.wait_for_compactions().unwrap_err().to_string();
    assert!(e.contains("panicked"), "{e}");
    assert_eq!(db.level_file_counts()[..2], [5, 0]);
    check(&db, &model, KEYS);
    drop(db);
    check(&open(&fs, split_once(false)), &model, KEYS);
}

/// The outputs of every range are protected from cleanup until the edit is
/// applied, those of finished ranges included.
#[test]
fn outputs_of_all_ranges_survive_a_concurrent_cleanup() {
    let (mem, gate, fs, model) = five_level0_files(true);
    let on_disk = || mem.list_dir(Path::new("/db")).unwrap();
    let tables = table_names(&mem).len();
    gate.arm_append();
    let db = open(&fs, split_once(true));
    gate.wait_until_blocked();
    wait_for("the other ranges", || table_names(&mem).len() >= tables + 4);
    let before = on_disk();
    db.inner.remove_obsolete_files().unwrap();
    let after = on_disk();
    assert!(
        before.iter().all(|name| after.contains(name)),
        "cleanup deleted a pending output: {before:?}, {after:?}"
    );
    gate.release();
    db.wait_for_compactions().unwrap();
    assert_eq!(db.stats().subcompactions, 4);
    check(&db, &model, KEYS);
    check_files(&db, &mem);
}
