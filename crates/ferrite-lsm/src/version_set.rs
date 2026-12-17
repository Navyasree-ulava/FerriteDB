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

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

use ferrite_core::fs::FileSystem;
use ferrite_core::{Error, Result, SeqNo};
use ferrite_wal::{LogReader, LogWriter, RecoveryMode};

use crate::NUM_LEVELS;
use crate::filename::{CURRENT, FileKind};
use crate::version_edit::{FileMetaData, VersionEdit};

/// An immutable snapshot of the live files, shared by readers.
#[derive(Debug, Default, Clone)]
pub struct Version {
    /// Files per level. L0 is ordered by file number (oldest first); later
    /// levels by smallest key.
    pub files: [Vec<Arc<FileMetaData>>; NUM_LEVELS],
}

impl Version {
    fn apply(&self, edit: &VersionEdit) -> Result<Version> {
        let mut next = self.clone();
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
    manifest: LogWriter,
    manifest_number: u64,
}

impl VersionSet {
    /// Creates the MANIFEST and CURRENT for a brand-new database.
    pub fn create(fs: Arc<dyn FileSystem>, dir: &Path) -> Result<VersionSet> {
        // The first manifest takes file number 1.
        Self::install(fs, dir, Version::default(), 1, 0, SeqNo::ZERO)
    }

    /// Recovers state by replaying the MANIFEST named in CURRENT, then
    /// switches to a fresh MANIFEST holding a compact snapshot.
    pub fn recover(fs: Arc<dyn FileSystem>, dir: &Path) -> Result<VersionSet> {
        let manifest_name = read_current(fs.as_ref(), dir)?;
        let file = fs.open_sequential(&dir.join(&manifest_name))?;
        let mut reader = LogReader::new(file, RecoveryMode::TolerateCorruptedTail);

        let mut version = Version::default();
        let (mut next_file, mut log_number, mut last_seq) = (None, None, None);
        while let Some(record) = reader.read_record()? {
            let edit = VersionEdit::decode(&record)?;
            version = version.apply(&edit)?;
            next_file = edit.next_file_number.or(next_file);
            log_number = edit.log_number.or(log_number);
            last_seq = edit.last_sequence.or(last_seq);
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
        Self::install(fs, dir, version, next_file, log_number, last_seq)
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
    ) -> Result<VersionSet> {
        let manifest_number = next_file_number;
        next_file_number += 1;
        let path = dir.join(FileKind::Manifest(manifest_number).file_name());
        let mut manifest = LogWriter::new(fs.create(&path)?);
        let snapshot = VersionEdit {
            log_number: Some(log_number),
            next_file_number: Some(next_file_number),
            last_sequence: Some(last_sequence),
            deleted_files: Vec::new(),
            new_files: version
                .files
                .iter()
                .enumerate()
                .flat_map(|(level, files)| files.iter().map(move |f| (level, (**f).clone())))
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
            manifest,
            manifest_number,
        })
    }

    /// Appends `edit` to the MANIFEST, syncs, then makes it current.
    /// Missing bookkeeping fields are filled in from the in-memory state.
    pub fn log_and_apply(&mut self, mut edit: VersionEdit) -> Result<()> {
        if let Some(n) = edit.log_number {
            debug_assert!(n >= self.log_number, "log number must not go backwards");
        }
        edit.next_file_number = Some(self.next_file_number);
        edit.last_sequence = Some(edit.last_sequence.unwrap_or(self.last_sequence));
        let next = self.current.apply(&edit)?;
        self.manifest.add_record(&edit.encode())?;
        self.manifest.sync()?;
        self.old.retain(|v| v.strong_count() > 0);
        self.old.push(Arc::downgrade(&self.current));
        self.current = Arc::new(next);
        if let Some(n) = edit.log_number {
            self.log_number = n;
        }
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

    /// Number of the MANIFEST in use.
    pub fn manifest_number(&self) -> u64 {
        self.manifest_number
    }

    /// Numbers of every file still needed: tables of the current version and
    /// of older ones that readers hold, and the active MANIFEST. (Live WALs
    /// are decided by `log_number`.)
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
    use ferrite_core::fs::{CrashMode, MemFs};
    use ferrite_core::{InternalKey, ValueKind};

    fn meta(number: u64) -> FileMetaData {
        let k = |s: &[u8]| InternalKey::new(s, SeqNo::new(number).unwrap(), ValueKind::Put);
        FileMetaData {
            number,
            file_size: 100 * number,
            smallest: k(b"a"),
            largest: k(b"z"),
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
}
