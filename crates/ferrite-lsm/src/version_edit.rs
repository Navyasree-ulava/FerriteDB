//! Changes to the set of live files, as logged in the MANIFEST.
//!
//! Tags 1-5 are the original format. Tags 6-10 describe blob files
//! (`docs/KV-SEPARATION.md`); an edit without blob state never writes them,
//! so a database that has never used blobs keeps a MANIFEST that older builds
//! read. Older builds reject any tag they do not know, which is how they
//! refuse a database that does use blobs.

use ferrite_core::coding::{
    decode_length_prefixed, decode_varint64, put_length_prefixed, put_varint64,
};
use ferrite_core::{Error, InternalKey, Result, SeqNo};

use crate::NUM_LEVELS;

/// Feature bit: the database may hold blob files and value pointers.
pub const FEATURE_BLOB_FILES: u64 = 1;
/// Every feature bit this build understands.
pub const KNOWN_FEATURES: u64 = FEATURE_BLOB_FILES;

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
    /// Blob files that this table's value pointers reference, strictly
    /// increasing. Empty for a table that holds only inline values; such a
    /// table is written with the original tag, byte for byte.
    pub blob_refs: Vec<u64>,
}

/// Metadata of one live blob file, as added by an edit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlobFileMetaData {
    /// File number (see `filename`).
    pub number: u64,
    /// Size in bytes.
    pub file_size: u64,
    /// Number of records.
    pub record_count: u64,
    /// Sum of the stored (possibly compressed) value lengths.
    pub value_bytes: u64,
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
    /// Feature bitmask (`FEATURE_*`), replacing the previous one. Left out
    /// (`None`) by every edit of a database that never used a feature, so
    /// its records stay readable by older builds.
    pub features: Option<u64>,
    /// Files removed, as (level, file number).
    pub deleted_files: Vec<(usize, u64)>,
    /// Files added, as (level, metadata).
    pub new_files: Vec<(usize, FileMetaData)>,
    /// Blob files added.
    pub new_blob_files: Vec<BlobFileMetaData>,
    /// Blob files removed, by number.
    pub deleted_blob_files: Vec<u64>,
    /// Estimated garbage added to blob files, as (file number, bytes).
    pub blob_garbage: Vec<(u64, u64)>,
}

// Field tags. Values are part of the on-disk format.
const TAG_LOG_NUMBER: u64 = 1;
const TAG_NEXT_FILE: u64 = 2;
const TAG_LAST_SEQUENCE: u64 = 3;
const TAG_DELETED_FILE: u64 = 4;
const TAG_NEW_FILE: u64 = 5;
const TAG_FEATURES: u64 = 6;
const TAG_NEW_FILE_WITH_BLOBS: u64 = 7;
const TAG_NEW_BLOB_FILE: u64 = 8;
const TAG_DELETED_BLOB_FILE: u64 = 9;
const TAG_BLOB_GARBAGE: u64 = 10;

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
        if let Some(f) = self.features {
            put_varint64(&mut out, TAG_FEATURES);
            put_varint64(&mut out, f);
        }
        for &(level, number) in &self.deleted_files {
            put_varint64(&mut out, TAG_DELETED_FILE);
            put_varint64(&mut out, level as u64);
            put_varint64(&mut out, number);
        }
        for (level, f) in &self.new_files {
            let tag = if f.blob_refs.is_empty() {
                TAG_NEW_FILE
            } else {
                TAG_NEW_FILE_WITH_BLOBS
            };
            put_varint64(&mut out, tag);
            put_varint64(&mut out, *level as u64);
            put_varint64(&mut out, f.number);
            put_varint64(&mut out, f.file_size);
            put_length_prefixed(&mut out, f.smallest.as_bytes());
            put_length_prefixed(&mut out, f.largest.as_bytes());
            if !f.blob_refs.is_empty() {
                debug_assert!(
                    f.blob_refs.windows(2).all(|w| w[0] < w[1]),
                    "blob_refs must be strictly increasing"
                );
                put_varint64(&mut out, f.blob_refs.len() as u64);
                for &r in &f.blob_refs {
                    put_varint64(&mut out, r);
                }
            }
        }
        for b in &self.new_blob_files {
            put_varint64(&mut out, TAG_NEW_BLOB_FILE);
            put_varint64(&mut out, b.number);
            put_varint64(&mut out, b.file_size);
            put_varint64(&mut out, b.record_count);
            put_varint64(&mut out, b.value_bytes);
        }
        for &number in &self.deleted_blob_files {
            put_varint64(&mut out, TAG_DELETED_BLOB_FILE);
            put_varint64(&mut out, number);
        }
        for &(number, bytes) in &self.blob_garbage {
            put_varint64(&mut out, TAG_BLOB_GARBAGE);
            put_varint64(&mut out, number);
            put_varint64(&mut out, bytes);
        }
        out
    }

    /// Decodes a MANIFEST record, rejecting anything malformed. Feature bits
    /// are returned as found; `Version::apply` refuses unknown ones.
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
                TAG_FEATURES => {
                    // One record names the mask at most once.
                    if edit.features.is_some() {
                        return Err(bad());
                    }
                    edit.features = Some(varint(&mut src)?);
                }
                TAG_DELETED_FILE => {
                    let l = level(&mut src)?;
                    edit.deleted_files.push((l, varint(&mut src)?));
                }
                tag @ (TAG_NEW_FILE | TAG_NEW_FILE_WITH_BLOBS) => {
                    let l = level(&mut src)?;
                    let number = varint(&mut src)?;
                    let file_size = varint(&mut src)?;
                    let smallest = key(&mut src)?;
                    let largest = key(&mut src)?;
                    let mut blob_refs = Vec::new();
                    if tag == TAG_NEW_FILE_WITH_BLOBS {
                        let n = varint(&mut src)?;
                        // Each number takes at least one byte, which bounds
                        // the allocation by the record's length. A table
                        // without refs is always written with tag 5.
                        if n == 0 || n > src.len() as u64 {
                            return Err(bad());
                        }
                        blob_refs.reserve_exact(n as usize);
                        for _ in 0..n {
                            let r = varint(&mut src)?;
                            if blob_refs.last().is_some_and(|&prev| prev >= r) {
                                return Err(bad());
                            }
                            blob_refs.push(r);
                        }
                    }
                    edit.new_files.push((
                        l,
                        FileMetaData {
                            number,
                            file_size,
                            smallest,
                            largest,
                            blob_refs,
                        },
                    ));
                }
                TAG_NEW_BLOB_FILE => {
                    let number = varint(&mut src)?;
                    let file_size = varint(&mut src)?;
                    let record_count = varint(&mut src)?;
                    let value_bytes = varint(&mut src)?;
                    edit.new_blob_files.push(BlobFileMetaData {
                        number,
                        file_size,
                        record_count,
                        value_bytes,
                    });
                }
                TAG_DELETED_BLOB_FILE => edit.deleted_blob_files.push(varint(&mut src)?),
                TAG_BLOB_GARBAGE => {
                    let number = varint(&mut src)?;
                    edit.blob_garbage.push((number, varint(&mut src)?));
                }
                _ => return Err(bad()),
            }
        }
        Ok(edit)
    }
}

/// The MANIFEST codec as it was before blob files (commit 16a5b32), frozen
/// here so tests can show what an older build does with today's records.
/// Only the struct literals differ: they fill the new fields with defaults.
#[cfg(test)]
pub(crate) mod legacy {
    use super::*;

    pub(crate) fn encode(edit: &VersionEdit) -> Vec<u8> {
        let mut out = Vec::new();
        if let Some(n) = edit.log_number {
            put_varint64(&mut out, TAG_LOG_NUMBER);
            put_varint64(&mut out, n);
        }
        if let Some(n) = edit.next_file_number {
            put_varint64(&mut out, TAG_NEXT_FILE);
            put_varint64(&mut out, n);
        }
        if let Some(s) = edit.last_sequence {
            put_varint64(&mut out, TAG_LAST_SEQUENCE);
            put_varint64(&mut out, s.get());
        }
        for &(level, number) in &edit.deleted_files {
            put_varint64(&mut out, TAG_DELETED_FILE);
            put_varint64(&mut out, level as u64);
            put_varint64(&mut out, number);
        }
        for (level, f) in &edit.new_files {
            put_varint64(&mut out, TAG_NEW_FILE);
            put_varint64(&mut out, *level as u64);
            put_varint64(&mut out, f.number);
            put_varint64(&mut out, f.file_size);
            put_length_prefixed(&mut out, f.smallest.as_bytes());
            put_length_prefixed(&mut out, f.largest.as_bytes());
        }
        out
    }

    pub(crate) fn decode(mut src: &[u8]) -> Result<VersionEdit> {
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
                            blob_refs: Vec::new(),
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

    fn k(s: &str, n: u64) -> InternalKey {
        InternalKey::new(s.as_bytes(), SeqNo::new(n).unwrap(), ValueKind::Put)
    }

    fn table(number: u64, blob_refs: Vec<u64>) -> FileMetaData {
        FileMetaData {
            number,
            file_size: 4096,
            smallest: k("a", 5),
            largest: k("z", 9),
            blob_refs,
        }
    }

    fn sample() -> VersionEdit {
        VersionEdit {
            log_number: Some(12),
            next_file_number: Some(40),
            last_sequence: Some(SeqNo::new(1_000_000).unwrap()),
            deleted_files: vec![(0, 7), (3, 9)],
            new_files: vec![(0, table(39, Vec::new()))],
            ..VersionEdit::default()
        }
    }

    fn blob_sample() -> VersionEdit {
        VersionEdit {
            features: Some(FEATURE_BLOB_FILES),
            new_files: vec![
                (0, table(39, Vec::new())),
                (2, table(41, vec![30, 38, 300])),
            ],
            new_blob_files: vec![
                BlobFileMetaData {
                    number: 38,
                    file_size: 1 << 20,
                    record_count: 250,
                    value_bytes: 1_000_000,
                },
                BlobFileMetaData {
                    number: 300,
                    file_size: 40,
                    record_count: 0,
                    value_bytes: 0,
                },
            ],
            deleted_blob_files: vec![17, 18],
            blob_garbage: vec![(30, 4096), (38, 0)],
            ..sample()
        }
    }

    #[test]
    fn roundtrip() {
        let cleared = VersionEdit {
            features: Some(0),
            ..VersionEdit::default()
        };
        for e in [sample(), blob_sample(), cleared] {
            assert_eq!(VersionEdit::decode(&e.encode()).unwrap(), e);
        }
        assert_eq!(VersionEdit::decode(&[]).unwrap(), VersionEdit::default());
    }

    #[test]
    fn edits_without_blobs_encode_as_before() {
        for e in [sample(), VersionEdit::default()] {
            let enc = e.encode();
            assert_eq!(enc, legacy::encode(&e), "byte-identical to the old encoder");
            assert_eq!(legacy::decode(&enc).expect("an old build reads it"), e);
        }
    }

    #[test]
    fn old_decoder_rejects_every_blob_tag() {
        let one = |e: VersionEdit| e.encode();
        let records = [
            one(VersionEdit {
                features: Some(FEATURE_BLOB_FILES),
                ..VersionEdit::default()
            }),
            // Clearing the mask is also new; step 5 writes it only into a
            // MANIFEST that the next open replaces.
            one(VersionEdit {
                features: Some(0),
                ..VersionEdit::default()
            }),
            one(VersionEdit {
                new_files: vec![(1, table(5, vec![4]))],
                ..VersionEdit::default()
            }),
            one(VersionEdit {
                new_blob_files: blob_sample().new_blob_files,
                ..VersionEdit::default()
            }),
            one(VersionEdit {
                deleted_blob_files: vec![4],
                ..VersionEdit::default()
            }),
            one(VersionEdit {
                blob_garbage: vec![(4, 10)],
                ..VersionEdit::default()
            }),
            blob_sample().encode(),
        ];
        for r in &records {
            assert!(VersionEdit::decode(r).is_ok());
            let err = legacy::decode(r).unwrap_err();
            assert!(err.is_corruption(), "{err}");
        }
    }

    #[test]
    fn rejects_truncation_unknown_tags_and_bad_levels() {
        for full in [sample(), blob_sample()] {
            let enc = full.encode();
            for cut in 1..enc.len() {
                // Every strict prefix either fails or (at a field boundary)
                // decodes to a different, smaller edit; it never panics.
                if let Ok(e) = VersionEdit::decode(&enc[..cut]) {
                    assert_ne!(e, full);
                }
            }
        }
        assert!(VersionEdit::decode(&[99, 1]).is_err(), "unknown tag");
        assert!(
            VersionEdit::decode(&[11, 1]).is_err(),
            "first tag after blobs"
        );
        assert!(VersionEdit::decode(&[TAG_DELETED_FILE as u8, NUM_LEVELS as u8, 1]).is_err());
    }

    #[test]
    fn rejects_malformed_blob_fields() {
        // Tag 7 header for level 1, file 5, size 9, keys "a"@1 and "b"@1.
        let mut head = Vec::new();
        put_varint64(&mut head, TAG_NEW_FILE_WITH_BLOBS);
        put_varint64(&mut head, 1);
        put_varint64(&mut head, 5);
        put_varint64(&mut head, 9);
        put_length_prefixed(&mut head, k("a", 1).as_bytes());
        put_length_prefixed(&mut head, k("b", 1).as_bytes());
        let with_refs = |count: u64, refs: &[u64]| {
            let mut r = head.clone();
            put_varint64(&mut r, count);
            for &n in refs {
                put_varint64(&mut r, n);
            }
            r
        };
        assert!(VersionEdit::decode(&with_refs(2, &[3, 4])).is_ok());
        let bad = [
            ("no refs under tag 7", with_refs(0, &[])),
            ("count past the record", with_refs(u64::MAX, &[3])),
            ("count above what follows", with_refs(3, &[3, 4])),
            ("duplicate ref", with_refs(2, &[3, 3])),
            ("decreasing refs", with_refs(2, &[4, 3])),
            (
                "features twice",
                vec![TAG_FEATURES as u8, 1, TAG_FEATURES as u8, 1],
            ),
            (
                "blob file cut short",
                vec![TAG_NEW_BLOB_FILE as u8, 1, 2, 3],
            ),
            ("garbage cut short", vec![TAG_BLOB_GARBAGE as u8, 1]),
            ("deleted blob cut short", vec![TAG_DELETED_BLOB_FILE as u8]),
            (
                "overlong varint",
                vec![
                    TAG_DELETED_BLOB_FILE as u8,
                    0xff,
                    0xff,
                    0xff,
                    0xff,
                    0xff,
                    0xff,
                    0xff,
                    0xff,
                    0xff,
                    0xff,
                    0x01,
                ],
            ),
        ];
        for (what, r) in bad {
            let err = VersionEdit::decode(&r).unwrap_err();
            assert!(err.is_corruption(), "{what}: {err}");
        }
    }

    #[test]
    fn unknown_feature_bits_decode() {
        // Refusing them is `Version::apply`'s job, with a clearer error.
        let e = VersionEdit::decode(&[TAG_FEATURES as u8, 6]).unwrap();
        assert_eq!(e.features, Some(6));
    }
}
