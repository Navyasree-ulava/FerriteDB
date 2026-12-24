//! Key-value separation (`docs/KV-SEPARATION.md`): values moved into blob
//! files at flush, read back through gets, scans, snapshots and
//! transactions, carried through compaction, and recovered after crashes.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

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
use crate::{CompressionType, Db, Durability, Options, RecoveryMode, Stats, WriteBatch};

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
pub(crate) fn blob_files_on_disk(fs: &dyn FileSystem) -> BTreeSet<u64> {
    fs.list_dir(Path::new(DIR))
        .unwrap()
        .iter()
        .filter_map(|name| match FileKind::parse(name) {
            Some(FileKind::Blob(n)) => Some(n),
            _ => None,
        })
        .collect()
}

pub(crate) fn live_blob_files(db: &Db) -> BTreeSet<u64> {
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
pub(crate) fn check_refs(db: &Db) {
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
    /// Paths whose removal fails, like a file another process holds open
    /// without sharing delete access on Windows.
    stuck: Mutex<BTreeSet<PathBuf>>,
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
        if self.stuck.lock().unwrap().contains(path) {
            return Err(Error::from(std::io::Error::from(
                std::io::ErrorKind::PermissionDenied,
            )));
        }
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

/// Writes one separated value per step, synced, with explicit flushes, each
/// followed by the compactions it triggers. Returns how many writes were
/// acknowledged, how many were attempted, and the final statistics.
fn crash_workload(fs: Arc<FaultFs>, opts: &Options) -> (u32, u32, Stats) {
    let (mut durable, mut attempted) = (0, 0);
    let Ok(db) = Db::open_with_fs(fs as Arc<dyn FileSystem>, DIR, opts.clone()) else {
        return (0, 0, Stats::default());
    };
    for i in 0..STEPS {
        attempted = i + 1;
        let mut b = WriteBatch::new();
        b.put(crash_key(i), crash_value(i)).put("small", [i as u8]);
        if db.write_with(&b, Durability::Sync).is_err() {
            break;
        }
        durable = i + 1;
        if i % 6 == 5 && (db.flush().is_err() || db.wait_for_compactions().is_err()) {
            break;
        }
    }
    (durable, attempted, db.stats())
}

/// Runs [`crash_workload`] with power lost at every sync point and checks
/// what a reopen finds. Returns the statistics of the uninterrupted run.
fn crash_at_every_sync_point(opts: &Options) -> Stats {
    let fault_fs = |inner: Arc<MemFs>, syncs: usize| {
        Arc::new(FaultFs {
            inner,
            power: Arc::new(Power {
                syncs_left: AtomicUsize::new(syncs),
                syncs_seen: AtomicUsize::new(0),
            }),
            stuck: Mutex::default(),
        })
    };
    let probe = Arc::new(MemFs::new());
    let fs = fault_fs(probe.clone(), usize::MAX);
    let (durable, attempted, stats) = crash_workload(fs.clone(), opts);
    assert_eq!((durable, attempted), (STEPS, STEPS));
    let total = fs.power.syncs_seen.load(Ordering::SeqCst);
    let probe: Arc<dyn FileSystem> = probe;
    assert!(!blob_files_on_disk(probe.as_ref()).is_empty());

    for mode in [CrashMode::DropUnsynced, CrashMode::TornTail { seed: 7 }] {
        for point in 0..total + 2 {
            let mem = Arc::new(MemFs::new());
            let (durable, attempted, _) =
                crash_workload(fault_fs(mem.clone(), point.saturating_add(1)), opts);
            mem.crash(mode);
            let fs: Arc<dyn FileSystem> = mem;
            let db = open(&fs, opts.clone());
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
            // Compactions that the reopen starts may make files obsolete;
            // let them finish and clean up.
            db.wait_for_compactions().unwrap();
            db.inner.remove_obsolete_files().unwrap();
            assert_eq!(
                blob_files_on_disk(fs.as_ref()),
                live_blob_files(&db),
                "point {point}: orphan or missing blob files"
            );
        }
    }
    stats
}

/// A crash at any sync point, including between a flush's blob sync, table
/// sync, directory sync and MANIFEST record, loses no acknowledged write,
/// leaves no pointer to a missing value, and leaves no orphan blob file.
#[test]
fn crashes_at_every_sync_point_lose_nothing_and_leave_no_orphans() {
    let gc_off = Options {
        blob_gc_age_cutoff: 0.0,
        blob_gc_force_threshold: 1.0,
        ..opts(Some(16))
    };
    assert_eq!(crash_at_every_sync_point(&gc_off).blob_bytes_relocated, 0);
}

/// The same for compactions that relocate values: a crash with the new blob
/// file written but unsynced, synced but not yet named by the MANIFEST, or
/// named but with the old files not yet deleted.
#[test]
fn crashes_during_blob_garbage_collection_lose_nothing_and_leave_no_orphans() {
    let gc = Options {
        blob_gc_age_cutoff: 1.0,
        blob_gc_force_threshold: 0.2,
        ..opts(Some(16))
    };
    let stats = crash_at_every_sync_point(&gc);
    assert!(stats.blob_bytes_relocated > 0, "the workload relocates");
}

/// The same with compactions split into parallel ranges, so that a crash can
/// find several tables and blob files of one compaction part-written.
#[test]
fn crashes_during_subcompactions_lose_nothing_and_leave_no_orphans() {
    let split = Options {
        blob_gc_age_cutoff: 1.0,
        blob_gc_force_threshold: 0.2,
        target_file_size: 256,
        max_subcompactions: 4,
        ..opts(Some(80))
    };
    let stats = crash_at_every_sync_point(&split);
    assert!(stats.subcompactions > 0, "the workload splits");
    assert!(stats.blob_bytes_relocated > 0, "the workload relocates");
}

// ---- Garbage collection ----

/// Garbage accounting is exact while nothing has failed: each blob record is
/// named by exactly one table entry until it becomes garbage, so every live
/// blob file's records are either referenced or counted as garbage.
pub(crate) fn check_garbage(db: &Db) {
    use crate::blob_file::{FOOTER_SIZE, HEADER_SIZE};
    let (version, _) = db.inner.current_version();
    let mut referenced: BTreeMap<u64, u64> = BTreeMap::new();
    for f in version.files.iter().flatten() {
        let mut it = db.inner.tables.get(f.number).unwrap().iter();
        it.seek_to_first();
        while it.valid() {
            if ParsedInternalKey::parse(it.key()).unwrap().kind == ValueKind::BlobIndex {
                let p = BlobPointer::decode(it.value()).unwrap();
                *referenced.entry(p.file_number).or_default() += p.size;
            }
            it.next();
        }
        it.status().unwrap();
    }
    for (n, b) in &version.blob_files {
        assert_eq!(
            referenced.get(n).copied().unwrap_or(0) + b.garbage_bytes,
            b.meta.file_size - HEADER_SIZE - FOOTER_SIZE,
            "blob file {n}"
        );
    }
    let stats = db.stats();
    assert_eq!(
        stats.blob_garbage_bytes,
        version
            .blob_files
            .values()
            .map(|b| b.garbage_bytes)
            .sum::<u64>()
    );
}

/// Overwrites two of every three keys per generation, flushing and
/// compacting after each.
fn overwrite_generations(db: &Db, model: &mut Model, generations: std::ops::Range<u8>) {
    for generation in generations {
        for i in 0..120u32 {
            if (i + u32::from(generation)) % 3 == 0 {
                continue;
            }
            let v = vec![generation; 30 + (i % 20) as usize];
            db.put(i.to_be_bytes(), &v).unwrap();
            model.insert(i.to_be_bytes().to_vec(), v);
        }
        db.flush().unwrap();
        db.wait_for_compactions().unwrap();
        check_refs(db);
        check_garbage(db);
    }
}

#[test]
fn compactions_relocate_values_out_of_the_oldest_blob_files() {
    for cutoff in [0.0, 1.0] {
        let fs: Arc<dyn FileSystem> = Arc::new(MemFs::new());
        let gc = Options {
            blob_gc_age_cutoff: cutoff,
            blob_gc_force_threshold: 1.0,
            ..opts(Some(8))
        };
        let db = open(&fs, gc.clone());
        let mut model = Model::new();
        overwrite_generations(&db, &mut model, 0..6);
        assert_eq!(scan_all(&db).unwrap(), model);
        let stats = db.stats();
        assert!(stats.blob_garbage_bytes > 0 || cutoff > 0.0, "{stats:?}");
        assert_eq!(stats.blob_bytes_relocated > 0, cutoff > 0.0, "{stats:?}");
        assert_eq!(stats.blob_gc_compactions, 0);
        db.inner.remove_obsolete_files().unwrap();
        assert_eq!(blob_files_on_disk(fs.as_ref()), live_blob_files(&db));
        drop(db);

        // The estimates survive a reopen (the MANIFEST snapshot).
        let db = open(&fs, gc);
        check_garbage(&db);
        assert_eq!(scan_all(&db).unwrap(), model);
        for (k, v) in &model {
            assert_eq!(db.get(k).unwrap().as_ref(), Some(v));
        }
    }
}

/// A relocated value that is now below the threshold goes back into its
/// table instead of into a new blob file.
#[test]
fn relocation_inlines_values_below_a_raised_threshold() {
    let fs: Arc<dyn FileSystem> = Arc::new(MemFs::new());
    let db = open(&fs, opts(Some(8)));
    let mut model = Model::new();
    overwrite_generations(&db, &mut model, 0..3);
    let before = live_blob_files(&db);
    assert!(!before.is_empty());
    drop(db);

    let raised = Options {
        blob_gc_age_cutoff: 1.0,
        ..opts(Some(1000))
    };
    let db = open(&fs, raised);
    overwrite_generations(&db, &mut model, 3..5);
    assert!(db.stats().blob_bytes_relocated > 0);
    assert!(
        live_blob_files(&db).is_subset(&before),
        "no blob file was written"
    );
    assert_eq!(scan_all(&db).unwrap(), model);
}

/// With the option off, a compaction puts the values it reads back into
/// its tables. Once no table references a blob file the feature bit clears,
/// and after the next open the MANIFEST is one a pre-blob build reads.
#[test]
fn turning_separation_off_drains_blob_files_and_clears_the_feature_bit() {
    let fs: Arc<dyn FileSystem> = Arc::new(MemFs::new());
    // Levels too large to overflow, so the pointers stay in L1.
    let db = open(&fs, forced_opts(1.0));
    let mut model = Model::new();
    for generation in [1u8, 2] {
        for i in 0..100u32 {
            let v = vec![generation; 50];
            db.put(i.to_be_bytes(), &v).unwrap();
            model.insert(i.to_be_bytes().to_vec(), v);
        }
        db.flush().unwrap();
        db.wait_for_compactions().unwrap();
    }
    let (version, features) = db.inner.current_version();
    assert_eq!(features, crate::version_edit::FEATURE_BLOB_FILES);
    assert!(version.files[1].iter().any(|f| !f.blob_refs.is_empty()));
    drop((version, db));

    let off = Options {
        blob_value_threshold: None,
        ..forced_opts(1.0)
    };
    let db = open(&fs, off.clone());
    assert_eq!(scan_all(&db).unwrap(), model);
    assert!(!live_blob_files(&db).is_empty(), "opening drains nothing");
    // Two flushes spanning the keys, so L0 merges with the L1 file while
    // most of its pointers are still the newest versions.
    for _ in 0..2 {
        for i in [0u32, 99] {
            let v = vec![3; 50];
            db.put(i.to_be_bytes(), &v).unwrap();
            model.insert(i.to_be_bytes().to_vec(), v);
        }
        db.flush().unwrap();
        db.wait_for_compactions().unwrap();
    }
    let (version, features) = db.inner.current_version();
    assert!(version.blob_files.is_empty());
    assert_eq!(features, 0);
    assert!(db.stats().blob_bytes_relocated > 0);
    assert_eq!(db.stats().blob_bytes_written, 0);
    assert_eq!(scan_all(&db).unwrap(), model);
    drop(version);
    // The MANIFEST in use still holds the records from before.
    assert!(
        manifest_records(fs.as_ref())
            .iter()
            .any(|r| legacy::decode(r).is_err())
    );
    drop(db);

    let db = open(&fs, off);
    db.inner.remove_obsolete_files().unwrap();
    assert_blob_free(&db, fs.as_ref());
    assert_eq!(scan_all(&db).unwrap(), model);
}

/// The bottom level is never picked for compaction, so pointers in it that
/// no merge from above overlaps stay, and so do their blob files and the
/// feature bit.
#[test]
fn pointers_in_the_bottom_level_keep_the_feature_bit_set() {
    let bottom = crate::NUM_LEVELS - 1;
    let fs: Arc<dyn FileSystem> = Arc::new(MemFs::new());
    let db = open(&fs, opts(Some(8)));
    let mut model = Model::new();
    // Two L0 files reach the trigger, and leave nothing behind in L0.
    for _ in 0..2 {
        for i in 0..20u32 {
            let v = vec![1; 50];
            db.put(i.to_be_bytes(), &v).unwrap();
            model.insert(i.to_be_bytes().to_vec(), v);
        }
        db.flush().unwrap();
    }
    db.wait_for_compactions().unwrap();
    assert_eq!(db.stats().levels[0].files, 0, "setup");
    let (version, _) = db.inner.current_version();
    let refs_in = |v: &crate::version_set::Version| {
        v.files[bottom]
            .iter()
            .filter(|f| !f.blob_refs.is_empty())
            .map(|f| f.number)
            .collect::<Vec<_>>()
    };
    let stranded = refs_in(&version);
    assert!(!stranded.is_empty(), "setup: pointers reached the bottom");
    drop((version, db));

    let db = open(&fs, opts(None));
    // New data far from the old keys: its compactions never read them.
    for generation in 0..6u8 {
        for i in 0..120u32 {
            let k = (0xF000_0000 + i).to_be_bytes();
            let v = vec![generation; 50];
            db.put(k, &v).unwrap();
            model.insert(k.to_vec(), v);
        }
        db.flush().unwrap();
        db.wait_for_compactions().unwrap();
    }
    let (version, features) = db.inner.current_version();
    assert!(
        version.files[1..]
            .iter()
            .flatten()
            .any(|f| f.blob_refs.is_empty()),
        "setup: the new data was compacted"
    );
    assert_eq!(refs_in(&version), stranded);
    assert!(!version.blob_files.is_empty());
    assert_eq!(features, crate::version_edit::FEATURE_BLOB_FILES);
    assert_eq!(scan_all(&db).unwrap(), model);
    drop((version, db));
    let db = open(&fs, opts(None));
    let (version, features) = db.inner.current_version();
    assert_eq!(refs_in(&version), stranded);
    assert_eq!(features, crate::version_edit::FEATURE_BLOB_FILES);
    assert!(
        manifest_records(fs.as_ref())
            .iter()
            .any(|r| legacy::decode(r).is_err()),
        "an older build must still refuse this database"
    );
    assert_eq!(scan_all(&db).unwrap(), model);
}

/// Options for the forced-collection tests: one L1 file, and no level ever
/// over its limit, so only L0 and forced compactions run.
fn forced_opts(force: f64) -> Options {
    Options {
        write_buffer_size: 1 << 20,
        level0_file_compaction_trigger: 2,
        max_bytes_for_level_base: 1 << 30,
        target_file_size: 1 << 20,
        blob_value_threshold: Some(8),
        blob_gc_age_cutoff: 0.0,
        blob_gc_force_threshold: force,
        ..Options::default()
    }
}

#[test]
fn garbage_past_the_threshold_forces_a_compaction() {
    for force in [1.0, 0.5] {
        let fs: Arc<dyn FileSystem> = Arc::new(MemFs::new());
        let db = open(&fs, forced_opts(force));
        let mut model = Model::new();
        let mut first = None;
        for (generation, keys) in [(1u8, 0..100u32), (2, 0..60)] {
            for i in keys {
                let v = vec![generation; 50];
                db.put(i.to_be_bytes(), &v).unwrap();
                model.insert(i.to_be_bytes().to_vec(), v);
            }
            db.flush().unwrap();
            db.wait_for_compactions().unwrap();
            first = first.or_else(|| live_blob_files(&db).first().copied());
        }
        // The first blob file is 60% garbage: the L0 compaction dropped the
        // overwritten pointers but kept 40 others in L1.
        let first = first.unwrap();
        check_refs(&db);
        check_garbage(&db);
        let stats = db.stats();
        if force == 1.0 {
            assert_eq!(stats.blob_gc_compactions, 0);
            assert_eq!(stats.levels[1].files, 1);
            let (version, _) = db.inner.current_version();
            let b = &version.blob_files[&first];
            assert!(b.garbage_bytes * 10 > b.meta.file_size * 5, "{b:?}");
        } else {
            assert_eq!(stats.blob_gc_compactions, 1, "and then it stops");
            assert_eq!((stats.levels[1].files, stats.levels[2].files), (0, 1));
            assert!(!live_blob_files(&db).contains(&first));
            assert!(!blob_files_on_disk(fs.as_ref()).contains(&first));
            assert_eq!(stats.blob_bytes_relocated, 40 * (13 + 4 + 50));
        }
        assert_eq!(scan_all(&db).unwrap(), model);
    }
}

/// A snapshot and an iterator taken before a compaction relocates every
/// value keep reading the old values: the snapshot through the relocated
/// copies, the iterator through the old files, which its version keeps on
/// disk until it is dropped.
#[test]
fn readers_see_the_same_values_through_relocation() {
    let fs: Arc<dyn FileSystem> = Arc::new(MemFs::new());
    let gc = Options {
        blob_gc_age_cutoff: 1.0,
        ..forced_opts(1.0)
    };
    let db = open(&fs, gc);
    let write = |generation: u8| {
        for i in 0..100u32 {
            db.put(i.to_be_bytes(), vec![generation; 40]).unwrap();
        }
        db.flush().unwrap();
        db.wait_for_compactions().unwrap();
    };
    write(1);
    let old = live_blob_files(&db);
    let snap = db.snapshot();
    let mut iter = db.scan::<&[u8]>(..).unwrap();
    assert_eq!(iter.next().unwrap().unwrap().1, vec![1; 40]);

    write(2);
    assert!(db.stats().blob_bytes_relocated > 0);
    db.inner.remove_obsolete_files().unwrap();
    assert!(old.is_disjoint(&live_blob_files(&db)), "relocated away");
    assert!(
        old.is_subset(&blob_files_on_disk(fs.as_ref())),
        "the iterator's"
    );
    let rest: Vec<_> = iter.by_ref().collect::<Result<_>>().unwrap();
    assert_eq!(rest.len(), 99);
    assert!(rest.iter().all(|(_, v)| v == &vec![1; 40]));
    drop(iter);

    db.inner.remove_obsolete_files().unwrap();
    assert!(old.is_disjoint(&blob_files_on_disk(fs.as_ref())));
    assert!(old.iter().all(|b| !db.inner.blobs.cached().contains(b)));
    // The snapshot's versions now live only in the relocated copies.
    for i in 0..100u32 {
        assert_eq!(snap.get(i.to_be_bytes()).unwrap(), Some(vec![1; 40]));
        assert_eq!(db.get(i.to_be_bytes()).unwrap(), Some(vec![2; 40]));
    }
    check_refs(&db);
    check_garbage(&db);
}

/// One file that cannot be deleted does not keep the others.
#[test]
fn cleanup_keeps_going_past_a_file_it_cannot_delete() {
    let mem = Arc::new(MemFs::new());
    let fs = Arc::new(FaultFs {
        inner: mem.clone(),
        power: Arc::new(Power {
            syncs_left: AtomicUsize::new(usize::MAX),
            syncs_seen: AtomicUsize::new(0),
        }),
        stuck: Mutex::default(),
    });
    let db = Db::open_with_fs(fs.clone() as Arc<dyn FileSystem>, DIR, opts(Some(8))).unwrap();
    let names = ["000901.blob", "000902.sst", "000903.blob"];
    for name in names {
        mem.create(&Path::new(DIR).join(name)).unwrap();
    }
    fs.stuck
        .lock()
        .unwrap()
        .insert(Path::new(DIR).join(names[0]));
    let err = db
        .inner
        .delete_files(names.iter().map(|n| n.to_string()).collect())
        .unwrap_err();
    assert_eq!(err.io_kind(), Some(std::io::ErrorKind::PermissionDenied));
    let on_disk = mem.list_dir(Path::new(DIR)).unwrap();
    assert!(on_disk.contains(&names[0].to_string()));
    assert!(!on_disk.contains(&names[1].to_string()));
    assert!(!on_disk.contains(&names[2].to_string()));

    // A later cleanup gets it.
    fs.stuck.lock().unwrap().clear();
    db.inner.remove_obsolete_files().unwrap();
    assert!(
        !mem.list_dir(Path::new(DIR))
            .unwrap()
            .contains(&names[0].to_string())
    );
}

/// On the real file system, a blob file that garbage collection makes
/// obsolete is deleted even while a handle to it is open.
#[test]
fn obsolete_blob_files_are_deleted_while_open_on_the_real_file_system() {
    use ferrite_core::fs::StdFs;
    let dir = std::env::temp_dir().join(format!("ferrite-blob-gc-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let gc = Options {
        blob_gc_age_cutoff: 1.0,
        ..forced_opts(1.0)
    };
    let db = Db::open(&dir, gc).unwrap();
    for i in 0..100u32 {
        db.put(i.to_be_bytes(), vec![1; 40]).unwrap();
    }
    db.flush().unwrap();
    let first = *live_blob_files(&db).first().unwrap();
    let path = dir.join(FileKind::Blob(first).file_name());
    let handle = StdFs.open_random_access(&path).unwrap();
    for i in 0..50u32 {
        db.put(i.to_be_bytes(), vec![2; 40]).unwrap();
    }
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();
    assert!(!live_blob_files(&db).contains(&first));
    db.inner.remove_obsolete_files().unwrap();
    let mut header = [0u8; 8];
    handle.read_exact_at(&mut header, 0).unwrap();
    assert_eq!(&header, b"FERBLOB1", "the open handle still reads");
    drop(handle);
    // With older NTFS semantics the name lingers until the handle closes.
    db.inner.remove_obsolete_files().unwrap();
    assert!(!path.exists());
    for i in 0..100u32 {
        let want = if i < 50 { 2 } else { 1 };
        assert_eq!(db.get(i.to_be_bytes()).unwrap(), Some(vec![want; 40]));
    }
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}
