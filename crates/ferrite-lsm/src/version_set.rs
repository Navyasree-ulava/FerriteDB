//! The set of live files and the MANIFEST that persists it.
//!
//! Protocol (each step durable before the next):
//!
//! 1. A new MANIFEST is created with a full snapshot of the current state,
//!    synced, and its directory entry synced.
//! 2. `CURRENT` is replaced via write-temp → sync → rename → sync-dir.
//! 3. Later changes are appended to that MANIFEST as `VersionEdit`s and
//!    synced before they take effect in memory.
//!
//! A crash at any point leaves `CURRENT` naming a complete MANIFEST, whose
//! replay (tolerating a torn final record) gives the last committed state.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

use ferrite_core::fs::FileSystem;
use ferrite_core::{Error, Result, SeqNo};
use ferrite_wal::{LogReader, LogWriter, RecoveryMode};

use crate::NUM_LEVELS;
use crate::filename::{CURRENT, FileKind};
use crate::version_edit::{
    BlobFileMetaData, FEATURE_BLOB_FILES, FileMetaData, KNOWN_FEATURES, VersionEdit,
};

/// A live blob file and the garbage estimated in it so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlobFile {
    /// What the edit that added the file recorded.
    pub meta: BlobFileMetaData,
    /// Estimated bytes of values no table can reach any more. Only chooses
    /// what garbage collection rewrites; liveness uses `blob_refs`.
    pub garbage_bytes: u64,
}

/// An immutable snapshot of the live files, shared by readers.
#[derive(Debug, Default, Clone)]
pub struct Version {
    /// Files per level. L0 is ordered by file number (oldest first); later
    /// levels by smallest key.
    pub files: [Vec<Arc<FileMetaData>>; NUM_LEVELS],
    /// Live blob files by number.
    pub blob_files: BTreeMap<u64, BlobFile>,
}

impl Version {
    fn apply(&self, edit: &VersionEdit) -> Result<Version> {
        if let Some(f) = edit.features {
            check_known_features(f)?;
        }
        let mut next = self.clone();
        for b in &edit.new_blob_files {
            let file = BlobFile {
                meta: *b,
                garbage_bytes: 0,
            };
            if next.blob_files.insert(b.number, file).is_some() {
                return Err(Error::corruption(format!(
                    "version edit adds blob file {} twice",
                    b.number
                )));
            }
        }
        for &(number, bytes) in &edit.blob_garbage {
            let file = next.blob_files.get_mut(&number).ok_or_else(|| {
                Error::corruption(format!(
                    "version edit adds garbage to unknown blob file {number}"
                ))
            })?;
            file.garbage_bytes = file.garbage_bytes.saturating_add(bytes);
        }
        for &(level, number) in &edit.deleted_files {
            let before = next.files[level].len();
            next.files[level].retain(|f| f.number != number);
            if next.files[level].len() == before {
                return Err(Error::corruption(format!(
                    "version edit deletes unknown file {number} at level {level}"
                )));
            }
        }
        for (level, f) in &edit.new_files {
            next.files[*level].push(Arc::new(f.clone()));
        }
        for &number in &edit.deleted_blob_files {
            if next.blob_files.remove(&number).is_none() {
                return Err(Error::corruption(format!(
                    "version edit deletes unknown blob file {number}"
                )));
            }
        }
        // Tables already in `self` were checked when they were added, and a
        // blob file they reference cannot be deleted (below), so only the
        // new ones can dangle.
        for (_, f) in &edit.new_files {
            if let Some(r) = f
                .blob_refs
                .iter()
                .find(|r| !next.blob_files.contains_key(r))
            {
                return Err(Error::corruption(format!(
                    "table {} references unknown blob file {r}",
                    f.number
                )));
            }
        }
        if !edit.deleted_blob_files.is_empty() {
            let referenced = next
                .files
                .iter()
                .flatten()
                .flat_map(|f| f.blob_refs.iter())
                .find(|r| edit.deleted_blob_files.contains(r));
            if let Some(r) = referenced {
                return Err(Error::corruption(format!(
                    "version edit deletes blob file {r}, which a table still references"
                )));
            }
        }
        next.files[0].sort_by_key(|f| f.number);
        for (n, level) in next.files.iter_mut().enumerate().skip(1) {
            level.sort_by(|a, b| a.smallest.cmp(&b.smallest));
            // Reads rely on a level below L0 holding each key in one file.
            if level
                .windows(2)
                .any(|w| w[0].largest.user_key() >= w[1].smallest.user_key())
            {
                return Err(Error::corruption(format!(
                    "version edit leaves overlapping files at level {n}"
                )));
            }
        }
        Ok(next)
    }

    /// Number of live files across all levels.
    pub fn num_files(&self) -> usize {
        self.files.iter().map(Vec::len).sum()
    }

    /// Blob files that no table references.
    fn unreferenced_blob_files(&self) -> Vec<u64> {
        if self.blob_files.is_empty() {
            return Vec::new();
        }
        let referenced: HashSet<u64> = self
            .files
            .iter()
            .flatten()
            .flat_map(|f| f.blob_refs.iter().copied())
            .collect();
        self.blob_files
            .keys()
            .copied()
            .filter(|n| !referenced.contains(n))
            .collect()
    }
}

fn check_known_features(features: u64) -> Result<()> {
    let unknown = features & !KNOWN_FEATURES;
    if unknown != 0 {
        return Err(Error::unsupported(format!(
            "the MANIFEST uses format features {unknown:#x} that this build does not know; \
             open the database with the newer build that wrote it"
        )));
    }
    Ok(())
}

/// A version holding blob files must carry the blob feature bit, so that the
/// bit is durable whenever blob state is.
fn check_features_cover(version: &Version, features: u64) -> Result<()> {
    if !version.blob_files.is_empty() && features & FEATURE_BLOB_FILES == 0 {
        return Err(Error::corruption(
            "blob files are live but the blob feature bit is clear",
        ));
    }
    Ok(())
}

/// Owns the current [`Version`] and the MANIFEST log.
#[derive(Debug)]
pub struct VersionSet {
    fs: Arc<dyn FileSystem>,
    dir: PathBuf,
    current: Arc<Version>,
    /// Superseded versions that readers may still hold.
    old: Vec<Weak<Version>>,
    next_file_number: u64,
    log_number: u64,
    last_sequence: SeqNo,
    /// Feature bitmask in force (`FEATURE_*`); 0 for a database that holds
    /// no blob files.
    features: u64,
    manifest: LogWriter,
    manifest_number: u64,
    /// The first failure to append to or sync the MANIFEST. It is final: see
    /// [`log_and_apply`](Self::log_and_apply).
    manifest_error: Option<Error>,
}

impl VersionSet {
    /// Creates the MANIFEST and CURRENT for a brand-new database.
    pub fn create(fs: Arc<dyn FileSystem>, dir: &Path) -> Result<VersionSet> {
        // The first manifest takes file number 1.
        Self::install(fs, dir, Version::default(), 1, 0, SeqNo::ZERO, 0)
    }

    /// Recovers state by replaying the MANIFEST named in CURRENT, then
    /// switches to a fresh MANIFEST holding a compact snapshot.
    pub fn recover(fs: Arc<dyn FileSystem>, dir: &Path) -> Result<VersionSet> {
        let manifest_name = read_current(fs.as_ref(), dir)?;
        let file = fs.open_sequential(&dir.join(&manifest_name))?;
        let mut reader = LogReader::new(file, RecoveryMode::TolerateCorruptedTail);

        let mut version = Version::default();
        let (mut next_file, mut log_number, mut last_seq) = (None, None, None);
        let mut features = 0;
        while let Some(record) = reader.read_record()? {
            let edit = VersionEdit::decode(&record)?;
            version = version.apply(&edit)?;
            next_file = edit.next_file_number.or(next_file);
            log_number = edit.log_number.or(log_number);
            last_seq = edit.last_sequence.or(last_seq);
            features = edit.features.unwrap_or(features);
        }
        check_features_cover(&version, features)?;
        if version.blob_files.is_empty() {
            features &= !FEATURE_BLOB_FILES;
        }
        let (Some(next_file), Some(log_number), Some(last_seq)) = (next_file, log_number, last_seq)
        else {
            return Err(Error::corruption(format!(
                "{manifest_name} is missing required fields"
            )));
        };
        // A crash between reserving a number (creating a WAL or table) and
        // committing the edit leaves an orphan file numbered at or above
        // `next_file`. Skip past every number on disk so numbers stay unique
        // for the database's lifetime.
        let highest_on_disk = fs
            .list_dir(dir)?
            .iter()
            .filter_map(|name| match FileKind::parse(name)? {
                FileKind::Wal(n)
                | FileKind::Table(n)
                | FileKind::Blob(n)
                | FileKind::Manifest(n)
                | FileKind::Temp(n) => Some(n),
                FileKind::Current | FileKind::Lock => None,
            })
            .max()
            .unwrap_or(0);
        let next_file = next_file.max(highest_on_disk + 1);
        Self::install(fs, dir, version, next_file, log_number, last_seq, features)
    }

    /// Writes a new MANIFEST with a snapshot of the given state and points
    /// CURRENT at it.
    fn install(
        fs: Arc<dyn FileSystem>,
        dir: &Path,
        version: Version,
        mut next_file_number: u64,
        log_number: u64,
        last_sequence: SeqNo,
        features: u64,
    ) -> Result<VersionSet> {
        let manifest_number = next_file_number;
        next_file_number += 1;
        let path = dir.join(FileKind::Manifest(manifest_number).file_name());
        let mut manifest = LogWriter::new(fs.create(&path)?);
        // A database without features gets exactly the snapshot older
        // builds wrote; one with blobs repeats the feature bit here.
        let snapshot = VersionEdit {
            log_number: Some(log_number),
            next_file_number: Some(next_file_number),
            last_sequence: Some(last_sequence),
            features: (features != 0).then_some(features),
            deleted_files: Vec::new(),
            new_files: version
                .files
                .iter()
                .enumerate()
                .flat_map(|(level, files)| files.iter().map(move |f| (level, (**f).clone())))
                .collect(),
            new_blob_files: version.blob_files.values().map(|b| b.meta).collect(),
            deleted_blob_files: Vec::new(),
            blob_garbage: version
                .blob_files
                .values()
                .filter(|b| b.garbage_bytes > 0)
                .map(|b| (b.meta.number, b.garbage_bytes))
                .collect(),
        };
        manifest.add_record(&snapshot.encode())?;
        manifest.sync()?;
        fs.sync_dir(dir)?;
        set_current(fs.as_ref(), dir, manifest_number)?;
        Ok(VersionSet {
            fs,
            dir: dir.to_path_buf(),
            current: Arc::new(version),
            old: Vec::new(),
            next_file_number,
            log_number,
            last_sequence,
            features,
            manifest,
            manifest_number,
            manifest_error: None,
        })
    }

    /// Appends `edit` to the MANIFEST, syncs, then makes it current.
    /// Missing bookkeeping fields are filled in from the in-memory state,
    /// and the first edit that adds a blob file also sets the blob feature
    /// bit, so both become durable in the same record. Blob files that the
    /// edit leaves unreferenced are added to its deleted blob files, and an
    /// edit that leaves no blob files at all clears the feature bit.
    ///
    /// Once an append or sync of the MANIFEST has failed, every later call
    /// fails with the same error. The failed record may be half written, so
    /// that a record after it would make the MANIFEST unreadable, or whole,
    /// so that the next open applies an edit this process does not have. The
    /// files it names must not be deleted, and only reopening settles which.
    pub fn log_and_apply(&mut self, mut edit: VersionEdit) -> Result<()> {
        if let Some(e) = &self.manifest_error {
            return Err(e.clone());
        }
        if let Some(n) = edit.log_number {
            debug_assert!(n >= self.log_number, "log number must not go backwards");
        }
        edit.next_file_number = Some(self.next_file_number);
        edit.last_sequence = Some(edit.last_sequence.unwrap_or(self.last_sequence));
        if !edit.new_blob_files.is_empty() {
            let have = edit.features.unwrap_or(self.features);
            if have & FEATURE_BLOB_FILES == 0 {
                edit.features = Some(have | FEATURE_BLOB_FILES);
            }
        }
        let mut features = edit.features.unwrap_or(self.features);
        let mut next = self.current.apply(&edit)?;
        // A blob file whose last reference this edit removes is deleted by
        // the same edit, so the MANIFEST never keeps a file nothing can read.
        let unreferenced = next.unreferenced_blob_files();
        if !unreferenced.is_empty() {
            // Garbage counted in a file that goes away needs no record.
            edit.blob_garbage.retain(|(n, _)| !unreferenced.contains(n));
            edit.deleted_blob_files.extend(unreferenced);
            next = self.current.apply(&edit)?;
        }
        check_features_cover(&next, features)?;
        // With the last blob file gone, nothing needs a build that knows
        // blobs. This MANIFEST still holds blob records; the one the next
        // open installs will not, and older builds can read that one.
        if next.blob_files.is_empty() && features & FEATURE_BLOB_FILES != 0 {
            features &= !FEATURE_BLOB_FILES;
            edit.features = Some(features);
        }
        let logged = self
            .manifest
            .add_record(&edit.encode())
            .and_then(|()| self.manifest.sync());
        if let Err(e) = logged {
            self.manifest_error = Some(e.clone());
            return Err(e);
        }
        self.old.retain(|v| v.strong_count() > 0);
        self.old.push(Arc::downgrade(&self.current));
        self.current = Arc::new(next);
        if let Some(n) = edit.log_number {
            self.log_number = n;
        }
        self.features = features;
        self.last_sequence = edit
            .last_sequence
            .expect("set above")
            .max(self.last_sequence);
        Ok(())
    }

    /// Reserves a new file number.
    pub fn new_file_number(&mut self) -> u64 {
        let n = self.next_file_number;
        self.next_file_number += 1;
        n
    }

    /// The current version.
    pub fn current(&self) -> Arc<Version> {
        Arc::clone(&self.current)
    }

    /// WAL files numbered below this are obsolete.
    pub fn log_number(&self) -> u64 {
        self.log_number
    }

    /// Highest sequence number recorded in the MANIFEST.
    pub fn last_sequence(&self) -> SeqNo {
        self.last_sequence
    }

    /// Feature bitmask in force (`FEATURE_*` in `version_edit`).
    pub fn features(&self) -> u64 {
        self.features
    }

    /// Number of the MANIFEST in use.
    pub fn manifest_number(&self) -> u64 {
        self.manifest_number
    }

    /// Numbers of every file still needed: tables and blob files of the
    /// current version and of older ones that readers hold, and the active
    /// MANIFEST. (Live WALs are decided by `log_number`.) A blob file that a
    /// reachable table references is in that table's version, so the blob
    /// sets cover every `blob_refs`.
    pub fn live_files(&self) -> HashSet<u64> {
        let mut live: HashSet<u64> = self
            .old
            .iter()
            .filter_map(Weak::upgrade)
            .chain([Arc::clone(&self.current)])
            .flat_map(|v| {
                v.files
                    .iter()
                    .flatten()
                    .map(|f| f.number)
                    .chain(v.blob_files.keys().copied())
                    .collect::<Vec<_>>()
            })
            .collect();
        live.insert(self.manifest_number);
        live
    }

    /// The directory this version set manages.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The file system in use.
    pub fn fs(&self) -> &Arc<dyn FileSystem> {
        &self.fs
    }
}

/// Reads the MANIFEST file name from CURRENT.
fn read_current(fs: &dyn FileSystem, dir: &Path) -> Result<String> {
    let mut file = fs.open_sequential(&dir.join(CURRENT))?;
    let mut contents = Vec::new();
    let mut buf = [0u8; 64];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        contents.extend_from_slice(&buf[..n]);
        if contents.len() > 256 {
            return Err(Error::corruption("CURRENT is too long"));
        }
    }
    let text =
        std::str::from_utf8(&contents).map_err(|_| Error::corruption("CURRENT is not UTF-8"))?;
    let name = text
        .strip_suffix('\n')
        .ok_or_else(|| Error::corruption("CURRENT is truncated"))?;
    match FileKind::parse(name) {
        Some(FileKind::Manifest(_)) => Ok(name.to_owned()),
        _ => Err(Error::corruption(format!(
            "CURRENT names {name:?}, not a manifest"
        ))),
    }
}

/// Atomically points CURRENT at MANIFEST-`manifest_number`.
fn set_current(fs: &dyn FileSystem, dir: &Path, manifest_number: u64) -> Result<()> {
    let tmp = dir.join(FileKind::Temp(manifest_number).file_name());
    let mut f = fs.create(&tmp)?;
    f.append(format!("{}\n", FileKind::Manifest(manifest_number).file_name()).as_bytes())?;
    f.sync()?;
    drop(f);
    fs.rename(&tmp, &dir.join(CURRENT))?;
    fs.sync_dir(dir)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::version_edit::legacy;
    use ferrite_core::fs::{CrashMode, Fault, FaultKind, MemFs};
    use ferrite_core::{InternalKey, ValueKind};

    fn meta(number: u64) -> FileMetaData {
        let k = |s: &[u8]| InternalKey::new(s, SeqNo::new(number).unwrap(), ValueKind::Put);
        FileMetaData {
            number,
            file_size: 100 * number,
            smallest: k(b"a"),
            largest: k(b"z"),
            blob_refs: Vec::new(),
        }
    }

    fn setup() -> (Arc<MemFs>, PathBuf) {
        let fs = Arc::new(MemFs::new());
        let dir = PathBuf::from("/db");
        fs.create_dir_all(&dir).unwrap();
        (fs, dir)
    }

    fn add_file(vs: &mut VersionSet, last_seq: u64) -> u64 {
        let n = vs.new_file_number();
        let edit = VersionEdit {
            log_number: Some(n),
            last_sequence: Some(SeqNo::new(last_seq).unwrap()),
            new_files: vec![(0, meta(n))],
            ..VersionEdit::default()
        };
        vs.log_and_apply(edit).unwrap();
        n
    }

    #[test]
    fn create_apply_recover() {
        let (fs, dir) = setup();
        let mut vs = VersionSet::create(fs.clone(), &dir).unwrap();
        let a = add_file(&mut vs, 10);
        let b = add_file(&mut vs, 20);
        vs.log_and_apply(VersionEdit {
            deleted_files: vec![(0, a)],
            ..VersionEdit::default()
        })
        .unwrap();
        // Simulate a crashed flush: a number reserved and a file created,
        // but no edit committed.
        let next = vs.new_file_number();
        let orphan = dir.join(FileKind::Table(next).file_name());
        fs.create(&orphan).unwrap().sync().unwrap();
        drop(vs);

        let vs = VersionSet::recover(fs.clone(), &dir).unwrap();
        let files: Vec<u64> = vs.current().files[0].iter().map(|f| f.number).collect();
        assert_eq!(files, vec![b]);
        assert_eq!(vs.last_sequence().get(), 20);
        assert_eq!(vs.log_number(), b);
        assert!(vs.manifest_number() > next, "file numbers never reused");
        assert!(vs.live_files().contains(&vs.manifest_number()));
    }

    #[test]
    fn a_failed_manifest_write_is_final() {
        for kind in [FaultKind::Io, FaultKind::ShortWrite] {
            // The header, the payload and the sync.
            for after in 0..3 {
                let (fs, dir) = setup();
                let mut vs = VersionSet::create(fs.clone(), &dir).unwrap();
                let a = add_file(&mut vs, 10);
                fs.inject(Some(Fault {
                    after,
                    kind,
                    persistent: false,
                }));
                let drop_a = || VersionEdit {
                    deleted_files: vec![(0, a)],
                    ..VersionEdit::default()
                };
                assert!(vs.log_and_apply(drop_a()).is_err());
                // The disk works again, but a record after the failed one
                // could be unreadable.
                assert!(vs.log_and_apply(VersionEdit::default()).is_err());
                drop(vs);
                VersionSet::recover(fs, &dir)
                    .unwrap_or_else(|e| panic!("{kind:?} after {after}: {e}"));
            }
        }
    }

    #[test]
    fn deleting_an_unknown_file_is_corruption() {
        let (fs, dir) = setup();
        let mut vs = VersionSet::create(fs, &dir).unwrap();
        let err = vs
            .log_and_apply(VersionEdit {
                deleted_files: vec![(0, 99)],
                ..VersionEdit::default()
            })
            .unwrap_err();
        assert!(err.is_corruption());
    }

    #[test]
    fn files_sharing_a_user_key_below_level_0_are_corruption() {
        let (fs, dir) = setup();
        let mut vs = VersionSet::create(fs, &dir).unwrap();
        let file = |number, smallest: (&[u8], u64), largest: (&[u8], u64)| {
            let k = |(key, seq): (&[u8], u64)| {
                InternalKey::new(key, SeqNo::new(seq).unwrap(), ValueKind::Put)
            };
            FileMetaData {
                number,
                file_size: 100,
                smallest: k(smallest),
                largest: k(largest),
                blob_refs: Vec::new(),
            }
        };
        // Disjoint as internal keys, but both hold a version of "m".
        let edit = VersionEdit {
            new_files: vec![
                (1, file(10, (b"a", 1), (b"m", 9))),
                (1, file(11, (b"m", 5), (b"z", 2))),
            ],
            ..VersionEdit::default()
        };
        assert!(vs.log_and_apply(edit).unwrap_err().is_corruption());
        assert_eq!(vs.current().num_files(), 0);
    }

    #[test]
    fn crash_keeps_every_synced_edit() {
        for mode in [CrashMode::DropUnsynced, CrashMode::TornTail { seed: 3 }] {
            let (fs, dir) = setup();
            let mut vs = VersionSet::create(fs.clone(), &dir).unwrap();
            let added: Vec<u64> = (0..20).map(|i| add_file(&mut vs, i + 1)).collect();
            fs.crash(mode);
            let vs = VersionSet::recover(fs.clone(), &dir).unwrap();
            let files: Vec<u64> = vs.current().files[0].iter().map(|f| f.number).collect();
            assert_eq!(files, added, "{mode:?}");

            // Recover again after another crash right after recovery.
            fs.crash(mode);
            let vs = VersionSet::recover(fs.clone(), &dir).unwrap();
            assert_eq!(vs.current().files[0].len(), 20);
        }
    }

    #[test]
    fn bad_current_is_corruption() {
        let (fs, dir) = setup();
        drop(VersionSet::create(fs.clone(), &dir).unwrap());
        for contents in [&b"MANIFEST-000001"[..], b"000005.sst\n", b"\xff\n"] {
            let mut f = fs.create(&dir.join(CURRENT)).unwrap();
            f.append(contents).unwrap();
            f.sync().unwrap();
            let err = VersionSet::recover(fs.clone(), &dir).unwrap_err();
            assert!(err.is_corruption(), "{contents:?}: {err}");
        }
    }

    fn blob(number: u64) -> BlobFileMetaData {
        BlobFileMetaData {
            number,
            file_size: 1000 + number,
            record_count: number,
            value_bytes: 900 + number,
        }
    }

    /// Adds a blob file and an L0 table that references it, in one edit.
    fn add_blob_and_table(vs: &mut VersionSet) -> (u64, u64) {
        let b = vs.new_file_number();
        let t = vs.new_file_number();
        vs.log_and_apply(VersionEdit {
            new_files: vec![(
                0,
                FileMetaData {
                    blob_refs: vec![b],
                    ..meta(t)
                },
            )],
            new_blob_files: vec![blob(b)],
            ..VersionEdit::default()
        })
        .unwrap();
        (b, t)
    }

    /// Every record of the MANIFEST that CURRENT names.
    fn manifest_records(fs: &MemFs, dir: &Path) -> Vec<Vec<u8>> {
        let name = read_current(fs, dir).unwrap();
        let file = fs.open_sequential(&dir.join(name)).unwrap();
        let mut reader = LogReader::new(file, RecoveryMode::AbsoluteConsistency);
        let mut out = Vec::new();
        while let Some(r) = reader.read_record().unwrap() {
            out.push(r);
        }
        out
    }

    fn state(vs: &VersionSet) -> (Version, u64) {
        ((*vs.current()).clone(), vs.features())
    }

    fn same_version(a: &Version, b: &Version) {
        assert_eq!(a.files, b.files);
        assert_eq!(a.blob_files, b.blob_files);
    }

    #[test]
    fn databases_without_blobs_stay_readable_by_old_builds() {
        let (fs, dir) = setup();
        let mut vs = VersionSet::create(fs.clone(), &dir).unwrap();
        let a = add_file(&mut vs, 10);
        add_file(&mut vs, 20);
        vs.log_and_apply(VersionEdit {
            deleted_files: vec![(0, a)],
            ..VersionEdit::default()
        })
        .unwrap();
        assert_eq!(vs.features(), 0);
        // Check the appended edits, then the snapshot a reopen writes.
        for _ in 0..2 {
            for r in manifest_records(&fs, &dir) {
                let old = legacy::decode(&r).expect("an old build reads every record");
                assert_eq!(legacy::encode(&old), r, "byte-identical to the old encoder");
            }
            drop(vs);
            vs = VersionSet::recover(fs.clone(), &dir).unwrap();
            assert_eq!(vs.features(), 0);
        }
    }

    #[test]
    fn blob_state_survives_reopen_and_manifest_rotation() {
        let (fs, dir) = setup();
        let mut vs = VersionSet::create(fs.clone(), &dir).unwrap();
        add_file(&mut vs, 5);
        let (b1, t1) = add_blob_and_table(&mut vs);
        assert_eq!(
            vs.features(),
            FEATURE_BLOB_FILES,
            "set with the first blob file"
        );
        let (b2, t2) = add_blob_and_table(&mut vs);
        // A compaction-like edit: t1 and t2 become one L1 table that
        // references both blob files, with some garbage recorded.
        let t3 = vs.new_file_number();
        vs.log_and_apply(VersionEdit {
            deleted_files: vec![(0, t1), (0, t2)],
            new_files: vec![(
                1,
                FileMetaData {
                    blob_refs: vec![b1, b2],
                    ..meta(t3)
                },
            )],
            blob_garbage: vec![(b1, 300), (b2, 0), (b1, 50)],
            ..VersionEdit::default()
        })
        .unwrap();
        let (before, features) = state(&vs);
        assert_eq!(before.blob_files[&b1].garbage_bytes, 350);
        assert_eq!(before.blob_files[&b2].meta, blob(b2));
        assert_eq!(before.files[1][0].blob_refs, vec![b1, b2]);
        let live = vs.live_files();
        assert!(live.contains(&b1) && live.contains(&b2));

        // Each recover replays the MANIFEST and writes a new one holding a
        // single snapshot record; doing it twice replays a snapshot.
        for round in 0..2 {
            let old_manifest = vs.manifest_number();
            drop(vs);
            vs = VersionSet::recover(fs.clone(), &dir).unwrap();
            assert_ne!(vs.manifest_number(), old_manifest);
            let (after, f) = state(&vs);
            same_version(&after, &before);
            assert_eq!(f, features, "round {round}");

            let records = manifest_records(&fs, &dir);
            assert_eq!(records.len(), 1);
            let snap = VersionEdit::decode(&records[0]).unwrap();
            assert_eq!(snap.features, Some(FEATURE_BLOB_FILES));
            assert_eq!(
                snap.blob_garbage,
                vec![(b1, 350)],
                "zero garbage is left out"
            );
            // An old build refuses the database instead of misreading it.
            assert!(legacy::decode(&records[0]).unwrap_err().is_corruption());
        }

        // Crash-safety of the appended blob edits.
        let (b4, _) = add_blob_and_table(&mut vs);
        fs.crash(CrashMode::DropUnsynced);
        let vs = VersionSet::recover(fs.clone(), &dir).unwrap();
        assert!(vs.current().blob_files.contains_key(&b4));
    }

    #[test]
    fn deleting_blob_files_follows_their_references() {
        let (fs, dir) = setup();
        let mut vs = VersionSet::create(fs.clone(), &dir).unwrap();
        let (b1, t1) = add_blob_and_table(&mut vs);
        let (b2, t2) = add_blob_and_table(&mut vs);
        let held = vs.current();

        // Still referenced by t1: refused, and nothing changes.
        let err = vs
            .log_and_apply(VersionEdit {
                deleted_blob_files: vec![b1],
                ..VersionEdit::default()
            })
            .unwrap_err();
        assert!(err.is_corruption(), "{err}");
        assert_eq!(vs.current().blob_files.len(), 2);

        // The table and its blob file can go in the same edit.
        vs.log_and_apply(VersionEdit {
            deleted_files: vec![(0, t1)],
            deleted_blob_files: vec![b1],
            ..VersionEdit::default()
        })
        .unwrap();
        // A reader still holding the old version keeps b1 live.
        assert!(vs.live_files().contains(&b1));
        drop(held);
        assert!(!vs.live_files().contains(&b1));

        // Removing the last reference deletes the blob file in the same
        // edit, durably: it is gone after recovery too.
        vs.log_and_apply(VersionEdit {
            deleted_files: vec![(0, t2)],
            ..VersionEdit::default()
        })
        .unwrap();
        assert!(vs.current().blob_files.is_empty());
        assert!(!vs.live_files().contains(&b2));
        assert_eq!(vs.features(), 0, "cleared with the last blob file");
        drop(vs);
        let mut vs = VersionSet::recover(fs.clone(), &dir).unwrap();
        assert_eq!(vs.features(), 0);
        for r in manifest_records(&fs, &dir) {
            legacy::decode(&r).unwrap();
        }
        assert!(vs.current().blob_files.is_empty());
        // Deleting it again is refused.
        let err = vs
            .log_and_apply(VersionEdit {
                deleted_blob_files: vec![b2],
                ..VersionEdit::default()
            })
            .unwrap_err();
        assert!(err.is_corruption(), "{err}");

        // An explicit clear is accepted too, once no blob files are left.
        vs.log_and_apply(VersionEdit {
            features: Some(0),
            ..VersionEdit::default()
        })
        .unwrap();
        drop(vs);
        let vs = VersionSet::recover(fs.clone(), &dir).unwrap();
        assert_eq!(vs.features(), 0);
        for r in manifest_records(&fs, &dir) {
            legacy::decode(&r).unwrap();
        }
    }

    #[test]
    fn inconsistent_blob_edits_are_refused() {
        let (fs, dir) = setup();
        let mut vs = VersionSet::create(fs.clone(), &dir).unwrap();
        let (b, _) = add_blob_and_table(&mut vs);
        let edits = [
            (
                "dangling ref",
                VersionEdit {
                    new_files: vec![(
                        0,
                        FileMetaData {
                            blob_refs: vec![b, 999],
                            ..meta(50)
                        },
                    )],
                    ..VersionEdit::default()
                },
            ),
            (
                "ref to a blob file deleted in the same edit",
                VersionEdit {
                    new_files: vec![(
                        0,
                        FileMetaData {
                            blob_refs: vec![60],
                            ..meta(61)
                        },
                    )],
                    new_blob_files: vec![blob(60)],
                    deleted_blob_files: vec![60],
                    ..VersionEdit::default()
                },
            ),
            (
                "unknown blob file deleted",
                VersionEdit {
                    deleted_blob_files: vec![999],
                    ..VersionEdit::default()
                },
            ),
            (
                "blob file added twice",
                VersionEdit {
                    new_blob_files: vec![blob(b)],
                    ..VersionEdit::default()
                },
            ),
            (
                "garbage for an unknown blob file",
                VersionEdit {
                    blob_garbage: vec![(999, 1)],
                    ..VersionEdit::default()
                },
            ),
            (
                "feature bit cleared while blob files are live",
                VersionEdit {
                    features: Some(0),
                    ..VersionEdit::default()
                },
            ),
        ];
        let (before, features) = state(&vs);
        for (what, edit) in edits {
            let err = vs.log_and_apply(edit).unwrap_err();
            assert!(err.is_corruption(), "{what}: {err}");
            let (after, f) = state(&vs);
            same_version(&after, &before);
            assert_eq!(f, features, "{what}");
        }
        // None of them reached the MANIFEST.
        drop(vs);
        let vs = VersionSet::recover(fs.clone(), &dir).unwrap();
        same_version(&vs.current(), &before);
    }

    #[test]
    fn unknown_feature_bits_are_unsupported() {
        let (fs, dir) = setup();
        let mut vs = VersionSet::create(fs.clone(), &dir).unwrap();
        let future = VersionEdit {
            features: Some(FEATURE_BLOB_FILES | 0b100),
            ..VersionEdit::default()
        };
        let err = vs.log_and_apply(future.clone()).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)), "{err}");

        // As if a newer build had written it: recovery refuses, clearly.
        vs.manifest.add_record(&future.encode()).unwrap();
        vs.manifest.sync().unwrap();
        drop(vs);
        let err = VersionSet::recover(fs.clone(), &dir).unwrap_err();
        assert!(matches!(err, Error::Unsupported(_)), "{err}");
        assert!(err.to_string().contains("0x4"), "{err}");
    }

    #[test]
    fn blob_files_without_the_feature_bit_are_corruption() {
        // Only a foreign or damaged MANIFEST can hold this: `log_and_apply`
        // sets the bit itself.
        let (fs, dir) = setup();
        let mut vs = VersionSet::create(fs.clone(), &dir).unwrap();
        let edit = VersionEdit {
            new_blob_files: vec![blob(70)],
            ..VersionEdit::default()
        };
        vs.manifest.add_record(&edit.encode()).unwrap();
        vs.manifest.sync().unwrap();
        drop(vs);
        let err = VersionSet::recover(fs.clone(), &dir).unwrap_err();
        assert!(err.is_corruption(), "{err}");
    }
}
