//! Repairing databases that lost or damaged files.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use ferritedb::{CrashMode, Db, Error, FileSystem, MemFs, Options, RepairReport, repair_with_fs};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn options(blobs: bool) -> Options {
    let mut opts = Options::default();
    opts.write_buffer_size = 64 << 10;
    opts.blob_value_threshold = blobs.then_some(64);
    opts
}

fn open(fs: &MemFs, dir: &str, opts: Options) -> Db {
    Db::open_with_fs(Arc::new(fs.clone()), dir, opts).unwrap()
}

/// Several rounds of overwrites and deletes, so old versions are spread over
/// tables, and some recent writes that are only in the log.
fn build(fs: &MemFs, blobs: bool) -> Model {
    let db = open(fs, "/db", options(blobs));
    let mut model = Model::new();
    for round in 0..4 {
        for i in 0..300 {
            let key = format!("key{i:04}").into_bytes();
            if (i + round) % 7 == 0 {
                db.delete(&key).unwrap();
                model.remove(&key);
            } else {
                let value = format!("round {round} of {i} {}", "x".repeat(i % 120)).into_bytes();
                db.put(&key, &value).unwrap();
                model.insert(key, value);
            }
        }
        db.flush().unwrap();
    }
    db.wait_for_compactions().unwrap();
    db.put("in the log", "only").unwrap();
    model.insert(b"in the log".to_vec(), b"only".to_vec());
    db.delete("key0001").unwrap();
    model.remove(b"key0001".as_slice());
    model
}

fn files(fs: &MemFs, extension: &str) -> Vec<PathBuf> {
    let mut names = fs.list_dir(Path::new("/db")).unwrap();
    names.retain(|n| n.ends_with(extension) || n.starts_with(extension));
    names.iter().map(|n| Path::new("/db").join(n)).collect()
}

fn contents(fs: &MemFs, blobs: bool) -> Model {
    let db = open(fs, "/new", options(blobs));
    db.scan::<Vec<u8>>(..)
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn run(fs: &MemFs, blobs: bool) -> RepairReport {
    repair_with_fs(Arc::new(fs.clone()), "/db", "/new", options(blobs)).unwrap()
}

fn remove_manifest(fs: &MemFs) {
    for path in files(fs, "MANIFEST-") {
        fs.remove_file(&path).unwrap();
    }
    fs.remove_file(Path::new("/db/CURRENT")).unwrap();
}

fn overwrite(fs: &MemFs, path: &Path, edit: impl FnOnce(&mut Vec<u8>)) {
    let file = fs.open_random_access(path).unwrap();
    let mut data = vec![0; usize::try_from(file.size()).unwrap()];
    file.read_exact_at(&mut data, 0).unwrap();
    edit(&mut data);
    let mut out = fs.create(path).unwrap();
    out.append(&data).unwrap();
    out.sync().unwrap();
}

#[test]
fn everything_comes_back_without_the_manifest() {
    for blobs in [false, true] {
        let fs = MemFs::new();
        let model = build(&fs, blobs);
        remove_manifest(&fs);
        assert!(Db::open_with_fs(Arc::new(fs.clone()), "/db", options(blobs)).is_err());

        let report = run(&fs, blobs);
        assert_eq!(report.problems, Vec::<String>::new());
        assert_eq!(report.keys, model.len() as u64);
        assert!(contents(&fs, blobs) == model);
    }
}

/// A crash during compaction can leave a table and its replacement, so the
/// same write is read twice.
#[test]
fn a_write_in_two_tables_is_kept_once() {
    for blobs in [false, true] {
        let fs = MemFs::new();
        let model = build(&fs, blobs);
        for (i, table) in files(&fs, ".sst").iter().enumerate() {
            let copy = PathBuf::from(format!("/db/{:06}.sst", 900_000 + i));
            let file = fs.open_random_access(table).unwrap();
            let mut data = vec![0; usize::try_from(file.size()).unwrap()];
            file.read_exact_at(&mut data, 0).unwrap();
            let mut out = fs.create(&copy).unwrap();
            out.append(&data).unwrap();
            out.sync().unwrap();
        }

        let report = run(&fs, blobs);
        assert_eq!(report.problems, Vec::<String>::new());
        assert_eq!(report.keys, model.len() as u64);
        assert!(contents(&fs, blobs) == model);
    }
}

#[test]
fn the_repaired_database_is_durable() {
    let fs = MemFs::new();
    let model = build(&fs, false);
    remove_manifest(&fs);
    run(&fs, false);
    fs.crash(CrashMode::DropUnsynced);
    assert!(contents(&fs, false) == model);
}

#[test]
fn a_damaged_table_is_reported_and_the_rest_kept() {
    let fs = MemFs::new();
    build(&fs, false);
    remove_manifest(&fs);
    let table = files(&fs, ".sst").pop().unwrap();
    overwrite(&fs, &table, |data| data[10] ^= 0xff);

    let report = run(&fs, false);
    assert_eq!(report.problems.len(), 1, "{:?}", report.problems);
    assert!(report.problems[0].contains(".sst"));
    let found = contents(&fs, false);
    assert_eq!(found[b"in the log".as_slice()], b"only");
}

#[test]
fn a_damaged_log_is_reported() {
    let fs = MemFs::new();
    build(&fs, false);
    let log = files(&fs, ".log").pop().unwrap();
    overwrite(&fs, &log, |data| {
        let last = data.len() - 1;
        data[last] ^= 0xff;
    });

    let report = run(&fs, false);
    assert_eq!(report.problems.len(), 1, "{:?}", report.problems);
    assert!(report.problems[0].contains(".log"));
    // The damaged record was the delete, so the value before it is back.
    assert!(contents(&fs, false).contains_key(b"key0001".as_slice()));
}

#[test]
fn a_missing_blob_file_loses_only_its_keys() {
    let fs = MemFs::new();
    let model = build(&fs, true);
    fs.remove_file(&files(&fs, ".blob")[0]).unwrap();

    let report = run(&fs, true);
    assert!(!report.problems.is_empty());
    assert_eq!(
        report.keys + report.problems.len() as u64,
        model.len() as u64
    );
    let found = contents(&fs, true);
    assert!(found.iter().all(|(k, v)| model.get(k) == Some(v)));
}

#[test]
fn refuses_to_overwrite_or_repair_nothing() {
    let fs = MemFs::new();
    build(&fs, false);
    let refused = |from: &str, to: &str| {
        let result = repair_with_fs(Arc::new(fs.clone()), from, to, options(false));
        assert!(
            matches!(result, Err(Error::InvalidArgument(_))),
            "{result:?}"
        );
    };
    refused("/db", "/db");
    refused("/nothing", "/new");
}
