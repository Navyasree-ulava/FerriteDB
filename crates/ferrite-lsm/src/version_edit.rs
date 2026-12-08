//! Changes to the set of live files, as logged in the MANIFEST.

use ferrite_core::coding::{
    decode_length_prefixed, decode_varint64, put_length_prefixed, put_varint64,
};
use ferrite_core::{Error, InternalKey, Result, SeqNo};

use crate::NUM_LEVELS;

/// Metadata of one live SSTable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileMetaData {
    /// File number (see `filename`).
    pub number: u64,
    /// Size in bytes.
    pub file_size: u64,
    /// Smallest internal key in the table.
    pub smallest: InternalKey,
    /// Largest internal key in the table.
    pub largest: InternalKey,
}

/// A delta applied to the current version. Fields left `None` are unchanged.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VersionEdit {
    /// WAL files numbered below this are no longer needed.
    pub log_number: Option<u64>,
    /// Next unused file number.
    pub next_file_number: Option<u64>,
    /// Highest sequence number in any table.
    pub last_sequence: Option<SeqNo>,
    /// Files removed, as (level, file number).
    pub deleted_files: Vec<(usize, u64)>,
    /// Files added, as (level, metadata).
    pub new_files: Vec<(usize, FileMetaData)>,
}

// Field tags. Values are part of the on-disk format.
const TAG_LOG_NUMBER: u64 = 1;
const TAG_NEXT_FILE: u64 = 2;
const TAG_LAST_SEQUENCE: u64 = 3;
const TAG_DELETED_FILE: u64 = 4;
const TAG_NEW_FILE: u64 = 5;

impl VersionEdit {
    /// Encodes the edit as a MANIFEST record.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        if let Some(n) = self.log_number {
            put_varint64(&mut out, TAG_LOG_NUMBER);
            put_varint64(&mut out, n);
        }
        if let Some(n) = self.next_file_number {
            put_varint64(&mut out, TAG_NEXT_FILE);
            put_varint64(&mut out, n);
        }
        if let Some(s) = self.last_sequence {
            put_varint64(&mut out, TAG_LAST_SEQUENCE);
            put_varint64(&mut out, s.get());
        }
        for &(level, number) in &self.deleted_files {
            put_varint64(&mut out, TAG_DELETED_FILE);
            put_varint64(&mut out, level as u64);
            put_varint64(&mut out, number);
        }
        for (level, f) in &self.new_files {
            put_varint64(&mut out, TAG_NEW_FILE);
            put_varint64(&mut out, *level as u64);
            put_varint64(&mut out, f.number);
            put_varint64(&mut out, f.file_size);
            put_length_prefixed(&mut out, f.smallest.as_bytes());
            put_length_prefixed(&mut out, f.largest.as_bytes());
        }
        out
    }

    /// Decodes a MANIFEST record, rejecting anything malformed.
    pub fn decode(mut src: &[u8]) -> Result<VersionEdit> {
        fn varint(src: &mut &[u8]) -> Result<u64> {
            let (v, n) = decode_varint64(src).ok_or_else(bad)?;
            *src = &src[n..];
            Ok(v)
        }
        fn level(src: &mut &[u8]) -> Result<usize> {
            let l = varint(src)?;
            usize::try_from(l)
                .ok()
                .filter(|&l| l < NUM_LEVELS)
                .ok_or_else(bad)
        }
        fn key(src: &mut &[u8]) -> Result<InternalKey> {
            let (k, n) = decode_length_prefixed(src).ok_or_else(bad)?;
            *src = &src[n..];
            InternalKey::from_encoded(k.to_vec())
        }
        fn bad() -> Error {
            Error::corruption("malformed version edit")
        }

        let mut edit = VersionEdit::default();
        while !src.is_empty() {
            match varint(&mut src)? {
                TAG_LOG_NUMBER => edit.log_number = Some(varint(&mut src)?),
                TAG_NEXT_FILE => edit.next_file_number = Some(varint(&mut src)?),
                TAG_LAST_SEQUENCE => {
                    edit.last_sequence = Some(SeqNo::new(varint(&mut src)?).ok_or_else(bad)?)
                }
                TAG_DELETED_FILE => {
                    let l = level(&mut src)?;
                    edit.deleted_files.push((l, varint(&mut src)?));
                }
                TAG_NEW_FILE => {
                    let l = level(&mut src)?;
                    let number = varint(&mut src)?;
                    let file_size = varint(&mut src)?;
                    let smallest = key(&mut src)?;
                    let largest = key(&mut src)?;
                    edit.new_files.push((
                        l,
                        FileMetaData {
                            number,
                            file_size,
                            smallest,
                            largest,
                        },
                    ));
                }
                _ => return Err(bad()),
            }
        }
        Ok(edit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrite_core::ValueKind;

    fn sample() -> VersionEdit {
        let k = |s: &str, n| InternalKey::new(s.as_bytes(), SeqNo::new(n).unwrap(), ValueKind::Put);
        VersionEdit {
            log_number: Some(12),
            next_file_number: Some(40),
            last_sequence: Some(SeqNo::new(1_000_000).unwrap()),
            deleted_files: vec![(0, 7), (3, 9)],
            new_files: vec![(
                0,
                FileMetaData {
                    number: 39,
                    file_size: 4096,
                    smallest: k("a", 5),
                    largest: k("z", 9),
                },
            )],
        }
    }

    #[test]
    fn roundtrip() {
        let e = sample();
        assert_eq!(VersionEdit::decode(&e.encode()).unwrap(), e);
        assert_eq!(VersionEdit::decode(&[]).unwrap(), VersionEdit::default());
    }

    #[test]
    fn rejects_truncation_unknown_tags_and_bad_levels() {
        let enc = sample().encode();
        for cut in 1..enc.len() {
            // Every strict prefix either fails or (at a field boundary)
            // decodes to a different, smaller edit; it never panics.
            if let Ok(e) = VersionEdit::decode(&enc[..cut]) {
                assert_ne!(e, sample());
            }
        }
        assert!(VersionEdit::decode(&[99, 1]).is_err(), "unknown tag");
        assert!(VersionEdit::decode(&[TAG_DELETED_FILE as u8, NUM_LEVELS as u8, 1]).is_err());
    }
}
