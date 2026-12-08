//! Round-trip, crash and corruption tests for the WAL.

use std::path::{Path, PathBuf};

use ferrite_core::fs::{CrashMode, FileSystem, MemFs};
use proptest::prelude::*;

use crate::{BLOCK_SIZE, HEADER_SIZE, LogReader, LogWriter, RecoveryMode};

fn setup() -> (MemFs, PathBuf) {
    let fs = MemFs::new();
    fs.create_dir_all(Path::new("/db")).unwrap();
    (fs, PathBuf::from("/db/000001.log"))
}

/// A record whose bytes encode its index, so mix-ups are detectable.
fn record(i: usize, len: usize) -> Vec<u8> {
    (0..len)
        .map(|j| (i.wrapping_mul(31).wrapping_add(j) % 251) as u8)
        .collect()
}

fn write_all(fs: &MemFs, path: &Path, records: &[Vec<u8>]) {
    let mut w = LogWriter::new(fs.create(path).unwrap());
    for r in records {
        w.add_record(r).unwrap();
    }
    w.sync().unwrap();
    fs.sync_dir(path.parent().unwrap()).unwrap();
}

fn read_all(fs: &MemFs, path: &Path, mode: RecoveryMode) -> ferrite_core::Result<Vec<Vec<u8>>> {
    let mut r = LogReader::new(fs.open_sequential(path).unwrap(), mode);
    let mut out = Vec::new();
    while let Some(rec) = r.read_record()? {
        out.push(rec);
    }
    Ok(out)
}

fn file_bytes(fs: &MemFs, path: &Path) -> Vec<u8> {
    let f = fs.open_random_access(path).unwrap();
    let mut buf = vec![0u8; f.size() as usize];
    f.read_exact_at(&mut buf, 0).unwrap();
    buf
}

/// Replaces the file's contents (MemFs has no in-place editing).
fn rewrite(fs: &MemFs, path: &Path, bytes: &[u8]) {
    let mut w = fs.create(path).unwrap();
    w.append(bytes).unwrap();
    w.sync().unwrap();
}

#[test]
fn roundtrip_boundary_sizes() {
    let sizes = [
        0,
        1,
        100,
        BLOCK_SIZE - HEADER_SIZE,     // exactly fills the first block
        BLOCK_SIZE - HEADER_SIZE - 3, // leaves < HEADER_SIZE, forcing padding
        0,                            // empty record right after padding
        3 * BLOCK_SIZE,               // spans four blocks
        100_000,
    ];
    let records: Vec<_> = sizes
        .iter()
        .enumerate()
        .map(|(i, &n)| record(i, n))
        .collect();
    let (fs, path) = setup();
    write_all(&fs, &path, &records);
    assert_eq!(
        read_all(&fs, &path, RecoveryMode::AbsoluteConsistency).unwrap(),
        records
    );
}

#[test]
fn roundtrip_many_small_records() {
    let records: Vec<_> = (0..10_000).map(|i| record(i, i % 200)).collect();
    let (fs, path) = setup();
    write_all(&fs, &path, &records);
    assert_eq!(
        read_all(&fs, &path, RecoveryMode::AbsoluteConsistency).unwrap(),
        records
    );
}

#[test]
fn empty_log_has_no_records() {
    let (fs, path) = setup();
    write_all(&fs, &path, &[]);
    assert!(
        read_all(&fs, &path, RecoveryMode::AbsoluteConsistency)
            .unwrap()
            .is_empty()
    );
}

/// Writes `synced` records durably, then `unsynced` more without syncing,
/// crashes, and returns (all records, what recovery read back).
type Records = Vec<Vec<u8>>;

fn crash_scenario(mode: CrashMode, sizes: &[usize], synced: usize) -> (Records, Records) {
    let records: Vec<_> = sizes
        .iter()
        .enumerate()
        .map(|(i, &n)| record(i, n))
        .collect();
    let (fs, path) = setup();
    let mut w = LogWriter::new(fs.create(&path).unwrap());
    for r in &records[..synced] {
        w.add_record(r).unwrap();
    }
    w.sync().unwrap();
    fs.sync_dir(Path::new("/db")).unwrap();
    for r in &records[synced..] {
        w.add_record(r).unwrap();
    }
    w.flush().unwrap();
    fs.crash(mode);
    let got = read_all(&fs, &path, RecoveryMode::TolerateCorruptedTail).unwrap();
    (records, got)
}

#[test]
fn crash_drops_exactly_the_unsynced_records() {
    let sizes: Vec<usize> = (0..50).map(|i| 37 * i % 5000).collect();
    let (records, got) = crash_scenario(CrashMode::DropUnsynced, &sizes, 20);
    assert_eq!(got, records[..20]);
}

#[test]
fn torn_tail_recovers_a_prefix_that_includes_every_synced_record() {
    // Mix small and multi-block records so tears land in every position.
    let sizes: Vec<usize> = (0..40)
        .map(|i| if i % 7 == 0 { 70_000 } else { 50 + i * 13 })
        .collect();
    for seed in 0..64 {
        let (records, got) = crash_scenario(CrashMode::TornTail { seed }, &sizes, 15);
        assert!(got.len() >= 15, "seed {seed}: lost synced records");
        assert_eq!(got, records[..got.len()], "seed {seed}: not a prefix");
    }
}

#[test]
fn truncation_inside_the_last_record() {
    let records: Vec<_> = (0..10).map(|i| record(i, 10_000)).collect();
    let (fs, path) = setup();
    write_all(&fs, &path, &records);
    let bytes = file_bytes(&fs, &path);
    for cut in [bytes.len() - 1, bytes.len() - 5_000, bytes.len() - 10_003] {
        rewrite(&fs, &path, &bytes[..cut]);
        let got = read_all(&fs, &path, RecoveryMode::TolerateCorruptedTail).unwrap();
        assert_eq!(got, records[..9], "cut at {cut}");
        assert!(read_all(&fs, &path, RecoveryMode::AbsoluteConsistency).is_err());
    }
}

#[test]
fn corruption_before_the_tail_is_an_error_unless_skipping() {
    // ~6 blocks of 1 KiB records.
    let records: Vec<_> = (0..200).map(|i| record(i, 1000)).collect();
    let (fs, path) = setup();
    write_all(&fs, &path, &records);
    let mut bytes = file_bytes(&fs, &path);
    bytes[HEADER_SIZE + 10] ^= 0x40; // inside the first record's payload
    rewrite(&fs, &path, &bytes);

    assert!(
        read_all(&fs, &path, RecoveryMode::AbsoluteConsistency)
            .unwrap_err()
            .is_corruption()
    );
    assert!(
        read_all(&fs, &path, RecoveryMode::TolerateCorruptedTail)
            .unwrap_err()
            .is_corruption()
    );

    let mut r = LogReader::new(
        fs.open_sequential(&path).unwrap(),
        RecoveryMode::SkipAnyCorrupted,
    );
    let mut got = Vec::new();
    while let Some(rec) = r.read_record().unwrap() {
        got.push(rec);
    }
    assert!(r.corruptions() > 0);
    // Only the damaged block is lost; everything returned is genuine and in order.
    assert!(!got.is_empty() && got.len() < records.len());
    let first = records.iter().position(|x| *x == got[0]).unwrap();
    assert_eq!(got, records[first..first + got.len()]);
}

#[test]
fn zeroed_tail_is_treated_as_end_of_log() {
    let records: Vec<_> = (0..5).map(|i| record(i, 300)).collect();
    let (fs, path) = setup();
    write_all(&fs, &path, &records);
    let mut bytes = file_bytes(&fs, &path);
    bytes.extend(std::iter::repeat_n(0u8, 4096)); // e.g. preallocated space
    rewrite(&fs, &path, &bytes);
    assert_eq!(
        read_all(&fs, &path, RecoveryMode::TolerateCorruptedTail).unwrap(),
        records
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn arbitrary_records_roundtrip(
        records in proptest::collection::vec(
            proptest::collection::vec(any::<u8>(), 0..(2 * BLOCK_SIZE)),
            0..20,
        )
    ) {
        let (fs, path) = setup();
        write_all(&fs, &path, &records);
        prop_assert_eq!(read_all(&fs, &path, RecoveryMode::AbsoluteConsistency).unwrap(), records);
    }
}
