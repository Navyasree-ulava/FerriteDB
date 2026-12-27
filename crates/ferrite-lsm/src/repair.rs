//! Salvages a database that no longer opens.
//!
//! [`repair`] does not patch the damaged database. It reads every table and
//! log in it, keeps the newest version of each key by sequence number, and
//! writes those into a new database somewhere else. The damaged directory is
//! only read (apart from the empty `LOCK` file, if it was missing).
//!
//! The MANIFEST is not used, so it may be lost or damaged. Without it two
//! things cannot be known:
//!
//! * A deleted key can come back, if the file holding the old value is still
//!   on disk and compaction had already dropped the record of the deletion.
//! * Data in a damaged part of a file is lost, and an older value of the same
//!   key may be taken instead. Every such file is listed in the report.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use ferrite_core::fs::{FileSystem, RandomAccessFile, StdFs};
use ferrite_core::iter::{InternalIterator, VecIter};
use ferrite_core::key::{ParsedInternalKey, encode_internal_key};
use ferrite_core::{Error, Result, SeqNo, ValueKind};
use ferrite_sstable::Table;
use ferrite_wal::{LogReader, RecoveryMode};

use crate::batch::{BatchEntry, WriteBatch};
use crate::blob_file::{BlobPointer, read_value};
use crate::filename::{FileKind, LOCK};
use crate::merge::{BoxedIter, MergingIterator};
use crate::{Db, Durability, Options};

/// How much is gathered before it is written to the new database.
const BATCH_BYTES: usize = 1 << 20;

/// What [`repair`] read and wrote.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RepairReport {
    /// Table files found.
    pub tables: usize,
    /// Log files found.
    pub logs: usize,
    /// Keys written to the new database.
    pub keys: u64,
    /// What could not be read, one line each. Empty means nothing was lost
    /// to damage.
    pub problems: Vec<String>,
}

/// Copies everything readable in the database at `damaged` into a new one at
/// `new`, which must be empty or not exist. See the module docs for what a
/// repaired database can differ in.
///
/// `opts` are the options of the new database. No process may have the
/// damaged one open.
///
/// # Errors
///
/// Fails if `damaged` holds no tables or logs, if `new` already has files in
/// it, or if the new database cannot be written. In the last case `new` is
/// incomplete and should be deleted. Damage in `damaged` is not an error; it
/// is listed in [`RepairReport::problems`].
pub fn repair(
    damaged: impl AsRef<Path>,
    new: impl AsRef<Path>,
    opts: Options,
) -> Result<RepairReport> {
    repair_with_fs(Arc::new(StdFs), damaged, new, opts)
}

/// [`repair`] on the given file system.
///
/// # Errors
///
/// As for [`repair`].
pub fn repair_with_fs(
    fs: Arc<dyn FileSystem>,
    damaged: impl AsRef<Path>,
    new: impl AsRef<Path>,
    mut opts: Options,
) -> Result<RepairReport> {
    let (damaged, new) = (damaged.as_ref(), new.as_ref());
    if !fs.exists(damaged) {
        return Err(Error::invalid_argument(format!(
            "{} does not exist",
            damaged.display()
        )));
    }
    if fs.exists(new) && !fs.list_dir(new)?.is_empty() {
        return Err(Error::invalid_argument(format!(
            "{} is not empty",
            new.display()
        )));
    }
    let _lock = fs.lock_file(&damaged.join(LOCK))?;

    let (mut tables, mut logs) = (Vec::new(), Vec::new());
    for name in fs.list_dir(damaged)? {
        match FileKind::parse(&name) {
            Some(FileKind::Table(n)) => tables.push(n),
            Some(FileKind::Wal(n)) => logs.push(n),
            _ => {}
        }
    }
    if tables.is_empty() && logs.is_empty() {
        return Err(Error::invalid_argument(format!(
            "no tables or logs in {}",
            damaged.display()
        )));
    }
    tables.sort_unstable();
    logs.sort_unstable();
    let mut report = RepairReport {
        tables: tables.len(),
        logs: logs.len(),
        ..RepairReport::default()
    };

    let mut sources: Vec<BoxedIter> = Vec::new();
    for n in tables {
        let name = FileKind::Table(n).file_name();
        match open_table(fs.as_ref(), &damaged.join(&name), n, &mut report.problems) {
            Ok(source) => sources.push(source),
            Err(e) => report.problems.push(format!("{name} skipped, {e}")),
        }
    }
    let mut logged = Vec::new();
    for n in logs {
        let name = FileKind::Wal(n).file_name();
        let path = damaged.join(&name);
        if let Err(e) = read_log(fs.as_ref(), &path, &mut logged) {
            report
                .problems
                .push(format!("{name} is damaged, some writes may be lost, {e}"));
        }
    }
    sources.push(Box::new(VecIter::new(logged)));

    opts.create_if_missing = true;
    opts.error_if_exists = true;
    let db = Db::open_with_fs(Arc::clone(&fs), new, opts)?;
    let mut merged = MergingIterator::new(sources);
    merged.seek_to_first();
    let mut blobs = Blobs {
        fs: fs.as_ref(),
        dir: damaged,
        files: HashMap::new(),
    };
    let mut batch = WriteBatch::new();
    let mut newest: Option<Newest> = None;
    while merged.valid() {
        // Every source was read through once, so each key parses.
        let key = ParsedInternalKey::parse(merged.key())
            .ok_or_else(|| Error::corruption("malformed key"))?;
        if newest.as_ref().is_none_or(|n| n.key != key.user_key) {
            report_lost(newest.take(), &mut report.problems);
            newest = Some(Newest {
                key: key.user_key.to_vec(),
                seq: key.seqno,
                done: false,
                failure: None,
            });
        }
        let current = newest.as_mut().expect("set above");
        // The same write can be in two files, an old one and the one that
        // replaced it, so a failed read tries the next copy.
        if !current.done && key.seqno == current.seq {
            let value = match key.kind {
                ValueKind::Delete => Ok(None),
                ValueKind::Put => Ok(Some(merged.value().to_vec())),
                ValueKind::BlobIndex => blobs.read(merged.value(), key.user_key).map(Some),
            };
            match value {
                Ok(value) => {
                    current.done = true;
                    if let Some(value) = value {
                        batch.put(key.user_key, value);
                        report.keys += 1;
                    }
                }
                Err(e) => current.failure = Some(e),
            }
        }
        if batch.approximate_bytes() >= BATCH_BYTES {
            db.write_with(&batch, Durability::Buffered)?;
            batch.clear();
        }
        merged.next();
    }
    merged.status()?;
    report_lost(newest, &mut report.problems);
    db.write_with(&batch, Durability::Buffered)?;
    db.flush()?;
    Ok(report)
}

/// The newest version of the key being merged.
struct Newest {
    key: Vec<u8>,
    seq: SeqNo,
    done: bool,
    failure: Option<Error>,
}

fn report_lost(newest: Option<Newest>, problems: &mut Vec<String>) {
    if let Some(Newest {
        key,
        done: false,
        failure: Some(e),
        ..
    }) = newest
    {
        problems.push(format!("key \"{}\" lost, {e}", key.escape_ascii()));
    }
}

/// Reads a table through once and returns an iterator over the part of it
/// that can be read, noting in `problems` if that is not all of it.
fn open_table(
    fs: &dyn FileSystem,
    path: &Path,
    number: u64,
    problems: &mut Vec<String>,
) -> Result<BoxedIter> {
    let table = Table::open(fs.open_random_access(path)?, number)?;
    let mut it = table.iter_without_filling_cache();
    it.seek_to_first();
    let mut readable = 0;
    let mut damage = None;
    while it.valid() {
        if ParsedInternalKey::parse(it.key()).is_none() {
            damage = Some(Error::corruption("malformed key"));
            break;
        }
        readable += 1;
        it.next();
    }
    if let Some(e) = damage.or_else(|| it.status().err()) {
        problems.push(format!(
            "{} is damaged, kept its first {readable} entries, {e}",
            FileKind::Table(number).file_name()
        ));
    }
    Ok(Box::new(Prefix {
        inner: Box::new(table.iter_without_filling_cache()),
        length: readable,
        left: 0,
    }))
}

/// Adds every entry of one log to `entries`. Damaged records are skipped, and
/// the first is returned as the error.
fn read_log(fs: &dyn FileSystem, path: &Path, entries: &mut Vec<(Vec<u8>, Vec<u8>)>) -> Result<()> {
    // A strict read notices damage that the salvaging read passes over.
    let mut strict = LogReader::new(fs.open_sequential(path)?, RecoveryMode::AbsoluteConsistency);
    let damage = loop {
        match strict.read_record() {
            Ok(Some(_)) => {}
            Ok(None) => break None,
            Err(e) => break Some(e),
        }
    };
    let mut reader = LogReader::new(fs.open_sequential(path)?, RecoveryMode::SkipAnyCorrupted);
    let mut bad_batch = None;
    while let Some(record) = reader.read_record()? {
        match WriteBatch::from_encoded(record) {
            Ok(batch) => {
                for (seq, entry) in (batch.sequence().get()..).zip(batch.iter()) {
                    let Some(seq) = SeqNo::new(seq) else {
                        break;
                    };
                    let (user_key, kind, value) = match entry {
                        BatchEntry::Put { key, value } => (key, ValueKind::Put, value),
                        BatchEntry::Delete { key } => (key, ValueKind::Delete, &[][..]),
                    };
                    let mut key = Vec::new();
                    encode_internal_key(&mut key, user_key, seq, kind);
                    entries.push((key, value.to_vec()));
                }
            }
            Err(e) => bad_batch = Some(e),
        }
    }
    damage.or(bad_batch).map_or(Ok(()), Err)
}

/// The first `length` entries of another iterator. Only moves forward from
/// the start, which is all a merge of everything needs.
struct Prefix {
    inner: BoxedIter,
    length: u64,
    left: u64,
}

impl InternalIterator for Prefix {
    fn valid(&self) -> bool {
        self.left > 0 && self.inner.valid()
    }

    fn seek_to_first(&mut self) {
        self.left = self.length;
        self.inner.seek_to_first();
    }

    fn seek(&mut self, _target: &[u8]) {
        unreachable!("repair only reads from the start");
    }

    fn next(&mut self) {
        self.left -= 1;
        if self.left > 0 {
            self.inner.next();
        }
    }

    fn key(&self) -> &[u8] {
        self.inner.key()
    }

    fn value(&self) -> &[u8] {
        self.inner.value()
    }

    fn status(&self) -> Result<()> {
        // Damage past the prefix was reported when the table was opened.
        Ok(())
    }
}

/// The blob files of the damaged database, opened as they are needed.
struct Blobs<'a> {
    fs: &'a dyn FileSystem,
    dir: &'a Path,
    files: HashMap<u64, Arc<dyn RandomAccessFile>>,
}

impl Blobs<'_> {
    fn read(&mut self, pointer: &[u8], user_key: &[u8]) -> Result<Vec<u8>> {
        let pointer = BlobPointer::decode(pointer)?;
        let file = match self.files.get(&pointer.file_number) {
            Some(file) => file,
            None => {
                let name = FileKind::Blob(pointer.file_number).file_name();
                let file = self.fs.open_random_access(&self.dir.join(name))?;
                self.files.entry(pointer.file_number).or_insert(file)
            }
        };
        read_value(file.as_ref(), file.size(), &pointer, user_key)
    }
}
