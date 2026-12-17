//! Key-value separation (`docs/KV-SEPARATION.md`): values moved into blob
//! files at flush, read back through gets, scans, snapshots and
//! transactions, carried through compaction, and recovered after crashes.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use ferrite_core::fs::{
    CrashMode, FileLock, FileSystem, MemFs, RandomAccessFile, SequentialFile, WritableFile,
};
use ferrite_core::iter::InternalIterator;
use ferrite_core::key::ParsedInternalKey;
use ferrite_core::{Error, Result, ValueKind};
use ferrite_wal::LogReader;
use proptest::prelude::*;

use crate::blob_file::BlobPointer;
use crate::filename::FileKind;
use crate::version_edit::legacy;
use crate::{CompressionType, Db, Durability, Options, RecoveryMode, WriteBatch};

const DIR: &str = "/db";
type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn open(fs: &Arc<dyn FileSystem>, opts: Options) -> Db {
    Db::open_with_fs(Arc::clone(fs), DIR, opts).unwrap()
}

/// Small files and levels, so that a few flushes compact all the way down.
fn opts(threshold: Option<usize>) -> Options {
    Options {
        write_buffer_size: 4096,
        block_size: 256,
        level0_file_compaction_trigger: 2,
        max_bytes_for_level_base: 1,
        level_size_multiplier: 2,
        target_file_size: 2048,
        blob_value_threshold: threshold,
        ..Options::default()
    }
}

fn scan_all(db: &Db) -> Result<Model> {
    db.scan::<&[u8]>(..)?.collect()
}

/// Numbers of the `.blob` files in the database directory.
fn blob_files_on_disk(fs: &dyn FileSystem) -> BTreeSet<u64> {
    fs.list_dir(Path::new(DIR))
        .unwrap()
        .iter()
        .filter_map(|name| match FileKind::parse(name) {
            Some(FileKind::Blob(n)) => Some(n),
            _ => None,
        })
        .collect()
}

fn live_blob_files(db: &Db) -> BTreeSet<u64> {
    db.inner
        .current_version()
        .0
        .blob_files
        .keys()
        .copied()
        .collect()
}

/// Every table's `blob_refs` is exactly the set of blob files its pointers
/// name, and every pointer decodes.
fn check_refs(db: &Db) {
    let (version, _) = db.inner.current_version();
    for f in version.files.iter().flatten() {
        let mut named = BTreeSet::new();
        let mut it = db.inner.tables.get(f.number).unwrap().iter();
        it.seek_to_first();
        while it.valid() {
            let parsed = ParsedInternalKey::parse(it.key()).unwrap();
            if parsed.kind == ValueKind::BlobIndex {
                named.insert(BlobPointer::decode(it.value()).unwrap().file_number);
            }
            it.next();
        }
        it.status().unwrap();
        assert_eq!(
            f.blob_refs,
            named.into_iter().collect::<Vec<_>>(),
            "refs of table {}",
            f.number
        );
        for r in &f.blob_refs {
            assert!(version.blob_files.contains_key(r));
        }
    }
}

/// Every record of the MANIFEST that CURRENT names.
fn manifest_records(fs: &dyn FileSystem) -> Vec<Vec<u8>> {
    let dir = Path::new(DIR);
    let current = fs
        .open_random_access(&dir.join(crate::filename::CURRENT))
        .unwrap();
    let mut name = vec![0; current.size() as usize];
    current.read_exact_at(&mut name, 0).unwrap();
    let name = String::from_utf8(name).unwrap();
    let file = fs.open_sequential(&dir.join(name.trim_end())).unwrap();
    let mut reader = LogReader::new(file, RecoveryMode::TolerateCorruptedTail);
    let mut records = Vec::new();
    while let Some(r) = reader.read_record().unwrap() {
        records.push(r);
    }
    records
}

/// A database that never separated a value looks exactly like one written
/// before blob support: no blob files, no feature bit, and a MANIFEST the
/// pre-blob codec reads.
fn assert_blob_free(db: &Db, fs: &dyn FileSystem) {
    let (version, features) = db.inner.current_version();
    assert!(version.blob_files.is_empty());
    assert_eq!(features, 0);
    assert!(
        version
            .files
            .iter()
            .flatten()
            .all(|f| f.blob_refs.is_empty())
    );
    assert!(blob_files_on_disk(fs).is_empty());
    for r in manifest_records(fs) {
        legacy::decode(&r).unwrap();
    }
}

fn value(key: u8, len: usize, salt: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (i.wrapping_mul(31) ^ salt.wrapping_mul(7) ^ usize::from(key)) as u8)
        .collect()
}

#[derive(Clone, Debug)]
enum Op {
    Put(u8, usize),
    Delete(u8),
    Flush,
    Compact,
    /// Reopens; the flag turns separation off for the "on" database until
    /// the next reopen (the option is not persistent).
    Reopen(bool),
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        8 => (0u8..16, prop::sample::select(vec![0usize, 3, 7, 8, 9, 40, 300]))
            .prop_map(|(k, len)| Op::Put(k, len)),
        2 => (0u8..16).prop_map(Op::Delete),
        1 => Just(Op::Flush),
        1 => Just(Op::Compact),
        1 => any::<bool>().prop_map(Op::Reopen),
    ]
}

fn check(db: &Db, model: &Model) {
    for k in 0..16u8 {
        assert_eq!(
            db.get([k]).unwrap(),
            model.get(&[k][..]).cloned(),
            "key {k}"
        );
    }
    assert_eq!(&scan_all(db).unwrap(), model);
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 24, ..ProptestConfig::default() })]

    /// The same operations against a database with separation off, one with
    /// it on (threshold 8, so values are a mix of inline and separated), and
    /// a `BTreeMap`.
    #[test]
    fn separation_on_and_off_match_a_model(ops in prop::collection::vec(op(), 1..60)) {
        let fs_off: Arc<dyn FileSystem> = Arc::new(MemFs::new());
        let fs_on: Arc<dyn FileSystem> = Arc::new(MemFs::new());
        let mut off = open(&fs_off, opts(None));
        let mut on = open(&fs_on, opts(Some(8)));
        let mut model = Model::new();
        for (i, op) in ops.iter().enumerate() {
            match *op {
                Op::Put(k, len) => {
                    let v = value(k, len, i);
                    off.put([k], &v).unwrap();
                    on.put([k], &v).unwrap();
                    model.insert(vec![k], v);
                }
                Op::Delete(k) => {
                    off.delete([k]).unwrap();
                    on.delete([k]).unwrap();
                    model.remove(&[k][..]);
                }
                Op::Flush => {
                    off.flush().unwrap();
                    on.flush().unwrap();
                }
                Op::Compact => {
                    for db in [&off, &on] {
                        db.flush().unwrap();
                        db.wait_for_compactions().unwrap();
                    }
                }
                Op::Reopen(disable) => {
                    drop((off, on));
                    off = open(&fs_off, opts(None));
                    on = open(&fs_on, opts(if disable { None } else { Some(8) }));
                }
            }
            if !matches!(op, Op::Put(..) | Op::Delete(_)) {
                check(&off, &model);
                check(&on, &model);
            }
        }
        for db in [&off, &on] {
            check(db, &model);
            db.flush().unwrap();
            db.wait_for_compactions().unwrap();
            check(db, &model);
            check_refs(db);
            db.inner.remove_obsolete_files().unwrap();
        }
        assert_blob_free(&off, fs_off.as_ref());
        // No orphans and nothing missing.
        assert_eq!(blob_files_on_disk(fs_on.as_ref()), live_blob_files(&on));
        drop((off, on));
        let on = open(&fs_on, opts(Some(8)));
        check(&on, &model);
    }
}

#[test]
fn large_values_move_to_blob_files_and_small_ones_stay_inline() {
    let fs: Arc<dyn FileSystem> = Arc::new(MemFs::new());
    let db = open(&fs, opts(Some(100)));
    db.put("small", vec![1u8; 99]).unwrap();
    db.put("large", vec![2u8; 100]).unwrap();
    db.flush().unwrap();
    let (version, features) = db.inner.current_version();
    assert_eq!(features, crate::version_edit::FEATURE_BLOB_FILES);
    assert_eq!(version.blob_files.len(), 1);
    let blob = version.blob_files.values().next().unwrap().meta;
    assert_eq!(blob.record_count, 1, "only the large value");
    assert_eq!(blob.value_bytes, 100);
    assert_eq!(db.get("small").unwrap(), Some(vec![1u8; 99]));
    assert_eq!(db.get("large").unwrap(), Some(vec![2u8; 100]));
    let stats = db.stats();
    assert_eq!((stats.blob_files, stats.blob_bytes), (1, blob.file_size));
    assert_eq!(stats.blob_reads, 1);
    assert_eq!(stats.blob_bytes_written, blob.file_size);
    check_refs(&db);
}

#[test]
fn small_values_only_never_create_a_blob_file() {
    let fs: Arc<dyn FileSystem> = Arc::new(MemFs::new());
    let db = open(&fs, opts(Some(1000)));
    for i in 0..200u32 {
        db.put(i.to_be_bytes(), [7u8; 50]).unwrap();
    }
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();
    db.inner.remove_obsolete_files().unwrap();
    assert_blob_free(&db, fs.as_ref());
}

#[test]
fn transactions_read_separated_values() {
    let fs: Arc<dyn FileSystem> = Arc::new(MemFs::new());
    let db = open(&fs, opts(Some(8)));
    db.put("a", vec![1u8; 64]).unwrap();
    db.put("b", vec![2u8; 64]).unwrap();
    db.flush().unwrap();
    let txn = db.transaction();
    assert_eq!(txn.get("a").unwrap(), Some(vec![1u8; 64]));
    let all: Model = txn
        .scan::<&[u8]>(..)
        .unwrap()
        .collect::<Result<_>>()
        .unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[&b"b"[..]], vec![2u8; 64]);
}

/// A snapshot and an iterator taken before every key is overwritten keep
/// reading the old values through flushes and compactions that drop every
/// other reference to the old blob files; the files go once they are
/// released.
#[test]
fn readers_keep_blob_files_through_compaction() {
    const KEYS: u32 = 200;
    let fs: Arc<dyn FileSystem> = Arc::new(MemFs::new());
    let db = open(&fs, opts(Some(8)));
    let write = |generation: u8| {
        for i in 0..KEYS {
            db.put(i.to_be_bytes(), vec![generation; 40]).unwrap();
        }
        db.flush().unwrap();
        db.wait_for_compactions().unwrap();
    };
    write(1);
    let old_blobs = live_blob_files(&db);
    assert!(!old_blobs.is_empty());

    // The iterator holds a version, not a snapshot, so compaction is free
    // to drop the versions it reads.
    let mut iter = db.scan::<&[u8]>(..).unwrap();
    let first = iter.next().unwrap().unwrap();
    let snap = db.snapshot();
    write(2);
    write(3);
    // The snapshot pins gen 1 in the tables; drop it and compact again so
    // that the current version no longer references gen 1 at all.
    let k = 7u32.to_be_bytes();
    assert_eq!(snap.get(k).unwrap(), Some(vec![1; 40]));
    let snap_all: Model = snap
        .scan::<&[u8]>(..)
        .unwrap()
        .collect::<Result<_>>()
        .unwrap();
    assert!(snap_all.values().all(|v| v == &vec![1; 40]));
    assert_eq!(snap_all.len(), KEYS as usize);
    drop(snap);
    write(4);
    db.inner.remove_obsolete_files().unwrap();
    let live = live_blob_files(&db);
    assert!(
        old_blobs.iter().all(|b| !live.contains(b)),
        "gen 1 is unreferenced now"
    );
    let on_disk = blob_files_on_disk(fs.as_ref());
    assert!(
        old_blobs.iter().all(|b| on_disk.contains(b)),
        "but the iterator's version keeps it"
    );

    assert_eq!(first.1, vec![1; 40]);
    let rest: Vec<_> = iter.by_ref().collect::<Result<_>>().unwrap();
    assert_eq!(rest.len(), KEYS as usize - 1);
    assert!(rest.iter().all(|(_, v)| v == &vec![1; 40]));
    drop(iter);

    db.inner.remove_obsolete_files().unwrap();
    assert_eq!(blob_files_on_disk(fs.as_ref()), live_blob_files(&db));
    assert!(old_blobs.iter().all(|b| !live_blob_files(&db).contains(b)));
    let open_files = db.inner.blobs.cached();
    assert!(
        old_blobs.iter().all(|b| !open_files.contains(b)),
        "deleted files are closed"
    );
    assert_eq!(db.get(k).unwrap(), Some(vec![4; 40]));
    check_refs(&db);
}

#[test]
fn values_replayed_from_the_wal_are_separated_by_the_recovery_flush() {
    let fs: Arc<dyn FileSystem> = Arc::new(MemFs::new());
    let db = open(
        &fs,
        Options {
            blob_value_threshold: Some(8),
            ..Options::default()
        },
    );
    db.put("k", vec![9u8; 500]).unwrap();
    db.put("s", "tiny").unwrap();
    drop(db); // Nothing flushed: the WAL holds both.
    let db = open(&fs, opts(Some(8)));
    assert_eq!(live_blob_files(&db).len(), 1);
    assert_eq!(db.get("k").unwrap(), Some(vec![9u8; 500]));
    assert_eq!(db.get("s").unwrap(), Some(b"tiny".to_vec()));
    check_refs(&db);
    drop(db);
    let db = open(&fs, opts(None));
    assert_eq!(db.get("k").unwrap(), Some(vec![9u8; 500]));
    assert_eq!(blob_files_on_disk(fs.as_ref()), live_blob_files(&db));
}

#[test]
fn lz4_and_blobs_together() {
    let fs: Arc<dyn FileSystem> = Arc::new(MemFs::new());
    let o = Options {
        compression: CompressionType::Lz4,
        ..opts(Some(64))
    };
    let db = open(&fs, o.clone());
    let mut model = Model::new();
    let mut raw = 0;
    for i in 0..300u32 {
        let v = if i % 2 == 0 {
            // Compressible.
            format!("value {i} ").repeat(40).into_bytes()
        } else {
            // Incompressible: separated, stored raw.
            (0..400u32)
                .map(|j| (j.wrapping_mul(2_654_435_761) ^ i).to_le_bytes()[1])
                .collect()
        };
        raw += v.len() as u64;
        db.put(i.to_be_bytes(), &v).unwrap();
        model.insert(i.to_be_bytes().to_vec(), v);
    }
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();
    assert_eq!(scan_all(&db).unwrap(), model);
    let stats = db.stats();
    assert!(stats.blob_files > 0);
    assert!(
        stats.blob_bytes < raw * 3 / 4,
        "compressible values shrank: {} of {raw}",
        stats.blob_bytes
    );
    drop(db);
    let db = open(&fs, o);
    for (k, v) in &model {
        assert_eq!(db.get(k).unwrap().as_ref(), Some(v));
    }
    check_refs(&db);
}

/// Replaces the file at `name` with `edit` applied to its contents, durably.
fn rewrite(fs: &dyn FileSystem, name: &str, edit: impl FnOnce(&mut Vec<u8>)) {
    let path = Path::new(DIR).join(name);
    let file = fs.open_random_access(&path).unwrap();
    let mut data = vec![0; file.size() as usize];
    file.read_exact_at(&mut data, 0).unwrap();
    drop(file);
    edit(&mut data);
    let mut out = fs.create(&path).unwrap();
    out.append(&data).unwrap();
    out.sync().unwrap();
}

/// Writes 20 separated values in one blob file and closes the database.
fn one_blob_file(fs: &Arc<dyn FileSystem>) -> (u64, Model) {
    let db = open(fs, opts(Some(8)));
    let mut model = Model::new();
    for i in 0..20u8 {
        let v = vec![i; 100];
        db.put([i], &v).unwrap();
        model.insert(vec![i], v);
    }
    db.flush().unwrap();
    let blobs = live_blob_files(&db);
    assert_eq!(blobs.len(), 1);
    (blobs.into_iter().next().unwrap(), model)
}

/// Reads after damage: every get of a damaged value and every full scan
/// fails; nothing returns wrong data.
fn assert_reads_fail_or_match(db: &Db, model: &Model, expect_all_fail: bool) {
    let mut failed = 0;
    for (k, v) in model {
        match db.get(k) {
            Ok(got) => assert_eq!(got.as_ref(), Some(v), "wrong data for {k:?}"),
            Err(e) => {
                assert!(e.is_corruption() || e.io_kind().is_some(), "{e}");
                failed += 1;
            }
        }
    }
    if expect_all_fail {
        assert_eq!(failed, model.len());
    } else {
        assert!(failed > 0);
    }
    assert!(scan_all(db).is_err());
}

#[test]
fn a_missing_blob_file_is_an_error() {
    let fs: Arc<dyn FileSystem> = Arc::new(MemFs::new());
    let (blob, model) = one_blob_file(&fs);
    fs.remove_file(&Path::new(DIR).join(FileKind::Blob(blob).file_name()))
        .unwrap();
    let db = open(&fs, opts(Some(8)));
    assert_reads_fail_or_match(&db, &model, true);
}

#[test]
fn a_truncated_blob_file_is_corruption() {
    let fs: Arc<dyn FileSystem> = Arc::new(MemFs::new());
    let (blob, model) = one_blob_file(&fs);
    rewrite(fs.as_ref(), &FileKind::Blob(blob).file_name(), |d| {
        d.truncate(d.len() - 1)
    });
    let db = open(&fs, opts(Some(8)));
    assert_reads_fail_or_match(&db, &model, true);
    let err = db.get([3]).unwrap_err();
    assert!(err.is_corruption(), "{err}");
}

#[test]
fn a_flipped_byte_in_a_blob_value_is_corruption() {
    let fs: Arc<dyn FileSystem> = Arc::new(MemFs::new());
    let (blob, model) = one_blob_file(&fs);
    // Records are 13 + 1 + 100 bytes after the 12-byte header; damage the
    // middle of the fifth value.
    rewrite(fs.as_ref(), &FileKind::Blob(blob).file_name(), |d| {
        d[12 + 4 * 114 + 60] ^= 0x10
    });
    let db = open(&fs, opts(Some(8)));
    assert_reads_fail_or_match(&db, &model, false);
    let err = db.get([4]).unwrap_err();
    assert!(err.is_corruption(), "{err}");
    assert_eq!(db.get([5]).unwrap(), Some(vec![5; 100]));
}

#[test]
fn write_batches_never_carry_value_pointers() {
    let mut rep = WriteBatch::new();
    rep.put("k", "v");
    let mut bytes = rep.encoded().to_vec();
    let kind_at = bytes.len() - 1 - 1 - 1 - 1 - 1; // kind, len, 'k', len, 'v'
    assert_eq!(bytes[kind_at], ValueKind::Put as u8);
    bytes[kind_at] = ValueKind::BlobIndex as u8;
    let err = WriteBatch::from_encoded(bytes).unwrap_err();
    assert!(err.is_corruption(), "{err}");
}

// ---- Power failure at every sync point ----

#[derive(Debug)]
struct Power {
    syncs_left: AtomicUsize,
    syncs_seen: AtomicUsize,
}

impl Power {
    fn check(&self) -> Result<()> {
        if self.syncs_left.load(Ordering::SeqCst) == 0 {
            return Err(Error::from(std::io::Error::other("power lost")));
        }
        Ok(())
    }

    fn sync(&self) -> Result<()> {
        self.check()?;
        if self.syncs_left.fetch_sub(1, Ordering::SeqCst) == 1 {
            return self.check();
        }
        self.syncs_seen.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// Lets a fixed number of syncs through, then fails every mutation.
#[derive(Debug)]
struct FaultFs {
    inner: Arc<MemFs>,
    power: Arc<Power>,
}

#[derive(Debug)]
struct FaultFile {
    inner: Box<dyn WritableFile>,
    power: Arc<Power>,
}

impl WritableFile for FaultFile {
    fn append(&mut self, data: &[u8]) -> Result<()> {
        self.power.check()?;
        self.inner.append(data)
    }
    fn flush(&mut self) -> Result<()> {
        self.power.check()?;
        self.inner.flush()
    }
    fn sync(&mut self) -> Result<()> {
        self.power.sync()?;
        self.inner.sync()
    }
}

impl FileSystem for FaultFs {
    fn create_dir_all(&self, path: &Path) -> Result<()> {
        self.power.check()?;
        self.inner.create_dir_all(path)
    }
    fn create(&self, path: &Path) -> Result<Box<dyn WritableFile>> {
        self.power.check()?;
        Ok(Box::new(FaultFile {
            inner: self.inner.create(path)?,
            power: self.power.clone(),
        }))
    }
    fn open_sequential(&self, path: &Path) -> Result<Box<dyn SequentialFile>> {
        self.inner.open_sequential(path)
    }
    fn open_random_access(&self, path: &Path) -> Result<Arc<dyn RandomAccessFile>> {
        self.inner.open_random_access(path)
    }
    fn exists(&self, path: &Path) -> bool {
        self.inner.exists(path)
    }
    fn file_size(&self, path: &Path) -> Result<u64> {
        self.inner.file_size(path)
    }
    fn list_dir(&self, path: &Path) -> Result<Vec<String>> {
        self.inner.list_dir(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<()> {
        self.power.check()?;
        self.inner.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> Result<()> {
        self.power.check()?;
        self.inner.remove_file(path)
    }
    fn sync_dir(&self, path: &Path) -> Result<()> {
        self.power.sync()?;
        self.inner.sync_dir(path)
    }
    fn lock_file(&self, path: &Path) -> Result<FileLock> {
        self.inner.lock_file(path)
    }
}

const STEPS: u32 = 30;

fn crash_key(i: u32) -> [u8; 4] {
    i.to_be_bytes()
}

fn crash_value(i: u32) -> Vec<u8> {
    vec![i as u8; 64 + i as usize]
}

/// Writes one separated value per step, synced, with explicit flushes;
/// returns how many writes were acknowledged and how many were attempted.
fn crash_workload(fs: Arc<FaultFs>) -> (u32, u32) {
    let (mut durable, mut attempted) = (0, 0);
    let Ok(db) = Db::open_with_fs(fs as Arc<dyn FileSystem>, DIR, opts(Some(16))) else {
        return (0, 0);
    };
    for i in 0..STEPS {
        attempted = i + 1;
        let mut b = WriteBatch::new();
        b.put(crash_key(i), crash_value(i)).put("small", [i as u8]);
        if db.write_with(&b, Durability::Sync).is_err() {
            break;
        }
        durable = i + 1;
        if i % 6 == 5 && db.flush().is_err() {
            break;
        }
    }
    (durable, attempted)
}

/// A crash at any sync point, including between a flush's blob sync, table
/// sync, directory sync and MANIFEST record, loses no acknowledged write,
/// leaves no pointer to a missing value, and leaves no orphan blob file.
#[test]
fn crashes_at_every_sync_point_lose_nothing_and_leave_no_orphans() {
    let probe = Arc::new(MemFs::new());
    let fs = Arc::new(FaultFs {
        inner: probe.clone(),
        power: Arc::new(Power {
            syncs_left: AtomicUsize::new(usize::MAX),
            syncs_seen: AtomicUsize::new(0),
        }),
    });
    assert_eq!(crash_workload(fs.clone()), (STEPS, STEPS));
    let total = fs.power.syncs_seen.load(Ordering::SeqCst);
    let probe: Arc<dyn FileSystem> = probe;
    assert!(!blob_files_on_disk(probe.as_ref()).is_empty());

    for mode in [CrashMode::DropUnsynced, CrashMode::TornTail { seed: 7 }] {
        for point in 0..total + 2 {
            let mem = Arc::new(MemFs::new());
            let fault = Arc::new(FaultFs {
                inner: mem.clone(),
                power: Arc::new(Power {
                    syncs_left: AtomicUsize::new(point.saturating_add(1)),
                    syncs_seen: AtomicUsize::new(0),
                }),
            });
            let (durable, attempted) = crash_workload(fault);
            mem.crash(mode);
            let fs: Arc<dyn FileSystem> = mem;
            let db = open(&fs, opts(Some(16)));
            let mut recovered = 0;
            for i in 0..STEPS {
                match db.get(crash_key(i)) {
                    Ok(Some(v)) => {
                        assert_eq!(v, crash_value(i), "point {point}, key {i}");
                        assert!(i < attempted, "point {point}: unwritten key {i}");
                        assert_eq!(recovered, i, "point {point}: a gap before {i}");
                        recovered += 1;
                    }
                    Ok(None) => assert!(i >= durable, "point {point}: lost key {i}"),
                    Err(e) => panic!("point {point}, key {i}: {e}"),
                }
            }
            assert_eq!(
                scan_all(&db).unwrap().len(),
                recovered as usize + usize::from(recovered > 0)
            );
            check_refs(&db);
            assert_eq!(
                blob_files_on_disk(fs.as_ref()),
                live_blob_files(&db),
                "point {point}: orphan or missing blob files"
            );
        }
    }
}
