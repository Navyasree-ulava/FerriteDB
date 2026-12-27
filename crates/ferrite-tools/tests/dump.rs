//! Each dump, on files a real database wrote.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use ferrite_core::Result;
use ferritedb::{Db, Options};

type Dump = fn(&Path, &mut Vec<u8>) -> Result<()>;

fn run(dump: Dump, path: &Path) -> (String, Result<()>) {
    let mut out = Vec::new();
    let result = dump(path, &mut out);
    (String::from_utf8(out).unwrap(), result)
}

fn find(dir: &Path, wanted: impl Fn(&str) -> bool) -> PathBuf {
    let mut found: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| wanted(&p.file_name().unwrap().to_string_lossy()))
        .collect();
    found.sort();
    found.pop().expect("a file of that kind")
}

#[test]
fn shows_what_a_database_wrote() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::default()).unwrap();
    db.put("apple", "red").unwrap();
    db.put("banana", "yellow").unwrap();
    db.flush().unwrap();
    db.delete("apple").unwrap();
    db.put([0u8, 255], "x".repeat(100)).unwrap();
    drop(db);

    let (text, result) = run(
        ferrite_tools::sst_dump,
        &find(dir.path(), |n| n.ends_with(".sst")),
    );
    result.unwrap();
    assert_eq!(
        text,
        "1 put \"apple\" = \"red\"\n2 put \"banana\" = \"yellow\"\n2 entries\n"
    );

    let log = find(dir.path(), |n| n.ends_with(".log"));
    let (text, result) = run(ferrite_tools::wal_dump, &log);
    result.unwrap();
    assert!(
        text.starts_with("3 delete \"apple\"\n4 put \"\\x00\\xff\" = "),
        "{text}"
    );
    assert!(text.contains("... (100 bytes)"), "{text}");

    let manifest = find(dir.path(), |n| n.starts_with("MANIFEST-"));
    let (text, result) = run(ferrite_tools::manifest_dump, &manifest);
    result.unwrap();
    assert!(text.contains("add table"), "{text}");
    assert!(text.contains("\"apple\" to \"banana\""), "{text}");

    // A damaged tail is reported, after what could be read.
    fs::OpenOptions::new()
        .append(true)
        .open(&log)
        .unwrap()
        .write_all(&[1, 2, 3, 4, 5, 0, 1, 9])
        .unwrap();
    let (text, result) = run(ferrite_tools::wal_dump, &log);
    assert!(result.unwrap_err().is_corruption());
    assert!(text.starts_with("3 delete"), "{text}");
}
