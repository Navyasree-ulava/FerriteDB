//! Prints what is inside FerriteDB's files. Nothing here writes to them.
//!
//! Keys and values are bytes, so they are printed quoted, with anything that
//! is not printable ASCII escaped, and long ones are cut short.

use std::io::Write;
use std::path::Path;

use ferrite_core::fs::{FileSystem, StdFs};
use ferrite_core::iter::InternalIterator;
use ferrite_core::key::{ParsedInternalKey, ValueKind};
use ferrite_core::{Error, Result};
use ferrite_lsm::blob_file::BlobPointer;
use ferrite_lsm::version_edit::VersionEdit;
use ferrite_lsm::{BatchEntry, WriteBatch};
use ferrite_sstable::Table;
use ferrite_wal::{LogReader, RecoveryMode};

/// Bytes of a key or value shown before it is cut short.
const SHOWN: usize = 64;

/// Quotes and escapes `bytes`, cutting off what is past [`SHOWN`].
pub fn quote(bytes: &[u8]) -> String {
    let head = &bytes[..bytes.len().min(SHOWN)];
    let mut out = format!("\"{}\"", head.escape_ascii());
    if bytes.len() > SHOWN {
        out.push_str(&format!("... ({} bytes)", bytes.len()));
    }
    out
}

/// Calls `each` with every record of the log at `path`. Damage, including a
/// record cut short at the end, is an error after the records before it.
fn records(path: &Path, mut each: impl FnMut(Vec<u8>) -> Result<()>) -> Result<()> {
    let file = StdFs.open_sequential(path)?;
    let mut reader = LogReader::new(file, RecoveryMode::AbsoluteConsistency);
    while let Some(record) = reader.read_record()? {
        each(record)?;
    }
    Ok(())
}

/// Prints the writes in a write-ahead log, one per line.
pub fn wal_dump(path: &Path, out: &mut impl Write) -> Result<()> {
    records(path, |record| {
        let batch = WriteBatch::from_encoded(record)?;
        let first = batch.sequence().get();
        for (i, entry) in batch.iter().enumerate() {
            let seq = first + i as u64;
            match entry {
                BatchEntry::Put { key, value } => {
                    writeln!(out, "{seq} put {} = {}", quote(key), quote(value))?;
                }
                BatchEntry::Delete { key } => writeln!(out, "{seq} delete {}", quote(key))?,
            }
        }
        Ok(())
    })
}

/// Prints the changes a MANIFEST records, one edit after another.
pub fn manifest_dump(path: &Path, out: &mut impl Write) -> Result<()> {
    let mut number = 0;
    records(path, |record| {
        let edit = VersionEdit::decode(&record)?;
        number += 1;
        writeln!(out, "edit {number}")?;
        if let Some(n) = edit.log_number {
            writeln!(out, "  oldest log still needed: {n}")?;
        }
        if let Some(n) = edit.next_file_number {
            writeln!(out, "  next file number: {n}")?;
        }
        if let Some(s) = edit.last_sequence {
            writeln!(out, "  last sequence number: {}", s.get())?;
        }
        if let Some(f) = edit.features {
            writeln!(out, "  features: {f:#x}")?;
        }
        for (level, f) in &edit.new_files {
            writeln!(
                out,
                "  add table {} to level {level}, {} bytes, keys {} to {}",
                f.number,
                f.file_size,
                quote(f.smallest.user_key()),
                quote(f.largest.user_key()),
            )?;
        }
        for (level, n) in &edit.deleted_files {
            writeln!(out, "  remove table {n} from level {level}")?;
        }
        for b in &edit.new_blob_files {
            writeln!(
                out,
                "  add blob file {}, {} bytes, {} values",
                b.number, b.file_size, b.record_count
            )?;
        }
        for n in &edit.deleted_blob_files {
            writeln!(out, "  remove blob file {n}")?;
        }
        for (n, bytes) in &edit.blob_garbage {
            writeln!(out, "  blob file {n} gained {bytes} bytes of garbage")?;
        }
        Ok(())
    })
}

/// Prints every entry of a table, in order, with old versions and deletions.
pub fn sst_dump(path: &Path, out: &mut impl Write) -> Result<()> {
    let table = Table::open(StdFs.open_random_access(path)?, 0)?;
    let mut it = table.iter_without_filling_cache();
    it.seek_to_first();
    let mut entries = 0u64;
    while it.valid() {
        let key = ParsedInternalKey::parse(it.key())
            .ok_or_else(|| Error::corruption("an entry with a malformed key"))?;
        let (seq, user_key) = (key.seqno.get(), quote(key.user_key));
        match key.kind {
            ValueKind::Put => {
                writeln!(out, "{seq} put {user_key} = {}", quote(it.value()))?;
            }
            ValueKind::Delete => writeln!(out, "{seq} delete {user_key}")?,
            ValueKind::BlobIndex => {
                let p = BlobPointer::decode(it.value())?;
                writeln!(
                    out,
                    "{seq} put {user_key} = {} bytes at {} in blob file {}",
                    p.size, p.offset, p.file_number
                )?;
            }
        }
        entries += 1;
        it.next();
    }
    it.status()?;
    writeln!(out, "{entries} entries")?;
    Ok(())
}
