//! Bit flips and truncation in every on-disk file.
//!
//! Damage must be reported or be harmless. It must never panic, and a value
//! that was not written for a key must never be returned.

mod common;

use std::path::Path;
use std::sync::Arc;

use common::{DIR, Model, contents, open, small_options};
use ferritedb::{FileSystem, MemFs, Options, Result};

/// A database image: file name and contents.
type Image = Vec<(String, Vec<u8>)>;

fn read_file(fs: &MemFs, name: &str) -> Vec<u8> {
    let mut f = fs.open_sequential(&Path::new(DIR).join(name)).unwrap();
    let mut out = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        match f.read(&mut buf).unwrap() {
            0 => return out,
            n => out.extend_from_slice(&buf[..n]),
        }
    }
}

fn restore(image: &Image, damaged: &str, contents: &[u8]) -> Arc<MemFs> {
    let fs = Arc::new(MemFs::new());
    let dir = Path::new(DIR);
    fs.create_dir_all(dir).unwrap();
    for (name, data) in image {
        let mut f = fs.create(&dir.join(name)).unwrap();
        f.append(if name == damaged { contents } else { data })
            .unwrap();
        f.sync().unwrap();
    }
    fs.sync_dir(dir).unwrap();
    fs
}

fn key(i: usize) -> Vec<u8> {
    format!("key{i:03}").into_bytes()
}

fn value(i: usize) -> Vec<u8> {
    format!("value-{i:03}-{}", "x".repeat(20)).into_bytes()
}

const TABLE_KEYS: usize = 40;
const ALL_KEYS: usize = 50;

/// Two tables holding the first 40 keys, and a WAL holding the last 10.
fn build() -> (Image, Model) {
    let fs = Arc::new(MemFs::new());
    {
        let db = open(&fs, small_options(1 << 20)).unwrap();
        for i in 0..ALL_KEYS {
            db.put(key(i), value(i)).unwrap();
            if i + 1 == TABLE_KEYS / 2 || i + 1 == TABLE_KEYS {
                db.flush().unwrap();
                // Compaction runs in the background; wait so that the image
                // is the same every run.
                db.wait_for_compactions().unwrap();
            }
        }
    }
    let image = fs
        .list_dir(Path::new(DIR))
        .unwrap()
        .into_iter()
        .map(|name| {
            let data = read_file(&fs, &name);
            (name, data)
        })
        .collect();
    let model = (0..ALL_KEYS).map(|i| (key(i), value(i))).collect();
    (image, model)
}

/// Opens a damaged image and reads everything, by scan and by point lookup.
fn read_all(fs: &Arc<MemFs>, model: &Model) -> Result<Model> {
    let db = open(fs, Options::default())?;
    for (k, v) in model {
        // An error is acceptable here; the scan below reports it.
        if let Ok(Some(got)) = db.get(k) {
            assert_eq!(&got, v, "get returned wrong data");
        }
    }
    contents(&db)
}

/// Every one-byte corruption and every truncation of `data`.
fn damage(data: &[u8]) -> impl Iterator<Item = (String, Vec<u8>)> + '_ {
    let flips = (0..data.len()).map(|i| {
        let mut d = data.to_vec();
        d[i] ^= 1 << (i % 8);
        (format!("bit flip at {i}"), d)
    });
    let cuts = (0..data.len()).map(|n| (format!("truncated to {n}"), data[..n].to_vec()));
    flips.chain(cuts)
}

fn for_each_damage(suffix_or_prefix: &str, check: impl Fn(&str, Result<Model>, &Model)) {
    let (image, model) = build();
    let targets: Vec<_> = image
        .iter()
        .filter(|(name, _)| name.ends_with(suffix_or_prefix) || name.starts_with(suffix_or_prefix))
        .collect();
    assert!(!targets.is_empty(), "no file matches {suffix_or_prefix}");
    for (name, data) in targets {
        for (what, damaged) in damage(data) {
            let fs = restore(&image, name, &damaged);
            check(&format!("{name}: {what}"), read_all(&fs, &model), &model);
        }
    }
}

#[test]
fn undamaged_image_reads_back() {
    let (image, model) = build();
    let fs = restore(&image, "", &[]);
    assert_eq!(read_all(&fs, &model).unwrap(), model);
}

#[test]
fn damaged_tables_are_reported_or_harmless() {
    for_each_damage(".sst", |what, result, model| match result {
        Ok(got) => assert_eq!(&got, model, "{what}: silently lost or changed data"),
        Err(e) => assert!(e.is_corruption(), "{what}: unexpected error {e}"),
    });
}

/// A damaged final record looks like a torn write, so the default recovery
/// mode may drop it. Anything recovered must still be a prefix of the writes.
#[test]
fn damaged_wal_yields_an_error_or_a_write_prefix() {
    for_each_damage(".log", |what, result, model| match result {
        Ok(got) => {
            assert!(got.len() >= TABLE_KEYS, "{what}: lost flushed data");
            let prefix: Model = model
                .iter()
                .take(got.len())
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            assert_eq!(got, prefix, "{what}: not a prefix of the writes");
        }
        Err(e) => assert!(e.is_corruption(), "{what}: unexpected error {e}"),
    });
}

/// Like the WAL, a damaged final MANIFEST record is indistinguishable from a
/// torn write, so the last change can be dropped. What must never happen is
/// invented or altered data.
#[test]
fn damaged_manifest_never_yields_wrong_values() {
    for_each_damage("MANIFEST-", |what, result, model| {
        if let Ok(got) = result {
            for (k, v) in &got {
                assert_eq!(model.get(k), Some(v), "{what}: wrong data");
            }
        }
    });
}

#[test]
fn damaged_current_is_reported() {
    for_each_damage("CURRENT", |what, result, _| {
        assert!(result.is_err(), "{what}: opened with a damaged CURRENT");
    });
}

#[test]
fn missing_current_does_not_destroy_the_database() {
    let (image, _) = build();
    let without: Image = image
        .iter()
        .filter(|(name, _)| name != "CURRENT")
        .cloned()
        .collect();
    let fs = restore(&without, "", &[]);
    let err = open(&fs, Options::default()).expect_err("must not create over existing data");
    assert!(err.is_corruption(), "{err}");
    let names = fs.list_dir(Path::new(DIR)).unwrap();
    for (name, _) in &without {
        assert!(names.contains(name), "{name} was deleted");
    }
}
