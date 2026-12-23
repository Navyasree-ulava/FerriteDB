//! Blob files: values stored outside the LSM tree, and the pointers to them.
//!
//! See `docs/KV-SEPARATION.md` for the design. Flushes write blob files;
//! reads go through `crate::blob_cache`.
//!
//! # Layout (format version 1, integers little-endian)
//!
//! ```text
//! header : magic "FERBLOB1" (8) | format version u32
//! record*: masked crc32c u32 | key_len u32 | stored_len u32 | compression u8 | user key | stored value
//! footer : record count u64 | value bytes u64 | masked crc32c u32 | magic "FERBLOB1"
//! ```
//!
//! A record's CRC covers the rest of the record. The footer's CRC covers the
//! two counters before it. `value bytes` is the sum of the records'
//! `stored_len`, that is, after compression.

use ferrite_core::checksum::{crc32c, mask};
use ferrite_core::coding::{decode_varint64, put_fixed32, put_fixed64, put_varint64};
use ferrite_core::fs::{RandomAccessFile, WritableFile};
use ferrite_core::{Error, Result};
use ferrite_sstable::CompressionType;
use ferrite_sstable::compression::{compress, decompress};

/// Magic bytes at both ends of a blob file.
pub const MAGIC: [u8; 8] = *b"FERBLOB1";
/// Current format version, written into the header.
pub const FORMAT_VERSION: u32 = 1;
/// Size of the file header in bytes.
pub const HEADER_SIZE: u64 = 12;
/// Size of the file footer in bytes.
pub const FOOTER_SIZE: u64 = 28;
/// Bytes of a record before its key.
pub const RECORD_HEADER_SIZE: u64 = 13;

/// Location of one record in a blob file.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct BlobPointer {
    /// Number of the blob file.
    pub file_number: u64,
    /// Offset of the record from the start of the file.
    pub offset: u64,
    /// Length of the whole record, header and key included.
    pub size: u64,
}

impl BlobPointer {
    /// Upper bound on the encoded size (three 10-byte varints).
    pub const MAX_ENCODED_LEN: usize = 30;

    /// Appends the varint encoding of this pointer.
    pub fn encode_to(&self, dst: &mut Vec<u8>) {
        put_varint64(dst, self.file_number);
        put_varint64(dst, self.offset);
        put_varint64(dst, self.size);
    }

    /// Decodes a pointer that must occupy all of `src`.
    pub fn decode(src: &[u8]) -> Result<Self> {
        let parse = || {
            let (file_number, a) = decode_varint64(src)?;
            let (offset, b) = decode_varint64(&src[a..])?;
            let (size, c) = decode_varint64(&src[a + b..])?;
            (a + b + c == src.len()).then_some(BlobPointer {
                file_number,
                offset,
                size,
            })
        };
        parse().ok_or_else(|| Error::corruption("malformed blob pointer"))
    }
}

/// What a blob file contains, as recorded in its footer.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct BlobFileProperties {
    /// Length of the whole file in bytes.
    pub file_size: u64,
    /// Number of records.
    pub record_count: u64,
    /// Sum of the stored (possibly compressed) value lengths.
    pub value_bytes: u64,
}

/// Writes one blob file.
///
/// After any method returns an error, the file must be abandoned.
#[derive(Debug)]
pub struct BlobFileBuilder {
    file: Box<dyn WritableFile>,
    file_number: u64,
    compression: CompressionType,
    offset: u64,
    record_count: u64,
    value_bytes: u64,
}

impl BlobFileBuilder {
    /// Starts a blob file in `file`, which must be empty, by writing the header.
    pub fn new(
        mut file: Box<dyn WritableFile>,
        file_number: u64,
        compression: CompressionType,
    ) -> Result<Self> {
        let mut header = MAGIC.to_vec();
        put_fixed32(&mut header, FORMAT_VERSION);
        file.append(&header)?;
        Ok(BlobFileBuilder {
            file,
            file_number,
            compression,
            offset: HEADER_SIZE,
            record_count: 0,
            value_bytes: 0,
        })
    }

    /// Appends a record and returns the pointer to it.
    pub fn add(&mut self, user_key: &[u8], value: &[u8]) -> Result<BlobPointer> {
        let compressed = match self.compression {
            CompressionType::None => None,
            CompressionType::Lz4 => compress(value),
        };
        let (kind, stored) = match &compressed {
            Some(c) => (CompressionType::Lz4, c.as_slice()),
            None => (CompressionType::None, value),
        };
        let (Ok(key_len), Ok(stored_len)) =
            (u32::try_from(user_key.len()), u32::try_from(stored.len()))
        else {
            return Err(Error::invalid_argument(
                "key or value is too large for a blob record",
            ));
        };

        // The value is appended on its own, so it is never copied here.
        let mut head = Vec::with_capacity(RECORD_HEADER_SIZE as usize + user_key.len());
        put_fixed32(&mut head, 0);
        put_fixed32(&mut head, key_len);
        put_fixed32(&mut head, stored_len);
        head.push(kind as u8);
        head.extend_from_slice(user_key);
        let crc = ferrite_core::checksum::extend(crc32c(&head[4..]), stored);
        head[..4].copy_from_slice(&mask(crc).to_le_bytes());
        self.file.append(&head)?;
        self.file.append(stored)?;

        let pointer = BlobPointer {
            file_number: self.file_number,
            offset: self.offset,
            size: head.len() as u64 + u64::from(stored_len),
        };
        self.offset += pointer.size;
        self.record_count += 1;
        self.value_bytes += u64::from(stored_len);
        Ok(pointer)
    }

    /// Bytes written so far, header included and footer not.
    pub fn size(&self) -> u64 {
        self.offset
    }

    /// Writes the footer and syncs the file. The caller still has to sync the
    /// directory.
    pub fn finish(mut self) -> Result<BlobFileProperties> {
        let mut footer = Vec::with_capacity(FOOTER_SIZE as usize);
        put_fixed64(&mut footer, self.record_count);
        put_fixed64(&mut footer, self.value_bytes);
        let crc = mask(crc32c(&footer));
        put_fixed32(&mut footer, crc);
        footer.extend_from_slice(&MAGIC);
        self.file.append(&footer)?;
        self.file.sync()?;
        Ok(BlobFileProperties {
            file_size: self.offset + FOOTER_SIZE,
            record_count: self.record_count,
            value_bytes: self.value_bytes,
        })
    }
}

fn corrupt(what: &str) -> Error {
    Error::corruption(format!("blob file: {what}"))
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().expect("four bytes"))
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().expect("eight bytes"))
}

/// Validates the header and footer of a blob file and returns what the footer
/// says. `file_size` is the size recorded for the file when it was written.
pub fn read_properties(file: &dyn RandomAccessFile, file_size: u64) -> Result<BlobFileProperties> {
    if file_size < HEADER_SIZE + FOOTER_SIZE || file_size > file.size() {
        return Err(corrupt("file is truncated"));
    }
    let mut header = [0u8; HEADER_SIZE as usize];
    file.read_exact_at(&mut header, 0)?;
    if header[..8] != MAGIC {
        return Err(corrupt("bad header magic"));
    }
    if u32_at(&header, 8) != FORMAT_VERSION {
        return Err(corrupt("unknown format version"));
    }
    let mut footer = [0u8; FOOTER_SIZE as usize];
    file.read_exact_at(&mut footer, file_size - FOOTER_SIZE)?;
    if footer[20..] != MAGIC {
        return Err(corrupt("bad footer magic"));
    }
    if u32_at(&footer, 16) != mask(crc32c(&footer[..16])) {
        return Err(corrupt("footer checksum mismatch"));
    }
    Ok(BlobFileProperties {
        file_size,
        record_count: u64_at(&footer, 0),
        value_bytes: u64_at(&footer, 8),
    })
}

/// Reads the value that `pointer` leads to, checking that its record belongs
/// to `user_key`.
///
/// `file` must be the file named by `pointer.file_number`, and `file_size` the
/// size recorded for it when it was written. The pointer and the file contents
/// are both untrusted.
pub fn read_value(
    file: &dyn RandomAccessFile,
    file_size: u64,
    pointer: &BlobPointer,
    user_key: &[u8],
) -> Result<Vec<u8>> {
    // Everything that can be checked is checked before allocating `size`
    // bytes, including that the file on disk is really that long.
    if file_size > file.size() {
        return Err(corrupt("file is truncated"));
    }
    let records_end = file_size.saturating_sub(FOOTER_SIZE);
    let in_bounds = pointer.offset >= HEADER_SIZE
        && pointer
            .offset
            .checked_add(pointer.size)
            .is_some_and(|end| end <= records_end);
    let min_size = RECORD_HEADER_SIZE.saturating_add(user_key.len() as u64);
    let max_size = min_size.saturating_add(u64::from(u32::MAX));
    if !in_bounds || pointer.size < min_size || pointer.size > max_size {
        return Err(corrupt("pointer is out of bounds"));
    }
    let size = usize::try_from(pointer.size).map_err(|_| corrupt("record is too large"))?;
    let mut record = Vec::new();
    record
        .try_reserve_exact(size)
        .map_err(|_| Error::from(std::io::Error::from(std::io::ErrorKind::OutOfMemory)))?;
    record.resize(size, 0);
    file.read_exact_at(&mut record, pointer.offset)?;

    if u32_at(&record, 0) != mask(crc32c(&record[4..])) {
        return Err(corrupt("record checksum mismatch"));
    }
    let key_len = u64::from(u32_at(&record, 4));
    let stored_len = u64::from(u32_at(&record, 8));
    if RECORD_HEADER_SIZE + key_len + stored_len != pointer.size {
        return Err(corrupt("record lengths do not match the pointer"));
    }
    let value_start = RECORD_HEADER_SIZE as usize + key_len as usize;
    if &record[RECORD_HEADER_SIZE as usize..value_start] != user_key {
        return Err(corrupt("record belongs to a different key"));
    }
    match CompressionType::try_from(record[12]) {
        Ok(CompressionType::None) => {
            record.drain(..value_start);
            Ok(record)
        }
        Ok(CompressionType::Lz4) => decompress(&record[value_start..]).map_err(corrupt),
        Err(_) => Err(corrupt("unknown compression type")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrite_core::fs::{FileSystem, MemFs};
    use std::path::Path;
    use std::sync::Mutex;

    /// An in-memory file that records the largest read asked of it, which is
    /// also the size of the buffer the reader allocated.
    #[derive(Debug)]
    struct Bytes {
        data: Vec<u8>,
        largest_read: Mutex<usize>,
    }

    impl Bytes {
        fn new(data: Vec<u8>) -> Self {
            Bytes {
                data,
                largest_read: Mutex::new(0),
            }
        }
    }

    impl RandomAccessFile for Bytes {
        fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
            let mut largest = self.largest_read.lock().unwrap();
            *largest = (*largest).max(buf.len());
            let start = offset as usize;
            buf.copy_from_slice(&self.data[start..start + buf.len()]);
            Ok(())
        }

        fn size(&self) -> u64 {
            self.data.len() as u64
        }
    }

    fn build(
        compression: CompressionType,
        entries: &[(&[u8], &[u8])],
    ) -> (Vec<u8>, Vec<BlobPointer>, BlobFileProperties) {
        let fs = MemFs::new();
        fs.create_dir_all(Path::new("/db")).unwrap();
        let path = Path::new("/db/000007.blob");
        let mut b = BlobFileBuilder::new(fs.create(path).unwrap(), 7, compression).unwrap();
        let pointers = entries.iter().map(|(k, v)| b.add(k, v).unwrap()).collect();
        let props = b.finish().unwrap();
        let file = fs.open_random_access(path).unwrap();
        let mut data = vec![0; file.size() as usize];
        file.read_exact_at(&mut data, 0).unwrap();
        (data, pointers, props)
    }

    fn read(data: &[u8], pointer: &BlobPointer, key: &[u8]) -> Result<Vec<u8>> {
        read_value(&Bytes::new(data.to_vec()), data.len() as u64, pointer, key)
    }

    fn assert_corrupt<T: std::fmt::Debug>(result: Result<T>) {
        let err = result.unwrap_err();
        assert!(err.is_corruption(), "{err:?}");
    }

    /// A one-record file whose record has the given fields and a valid CRC.
    fn forged(key_len: u32, stored_len: u32, kind: u8, body: &[u8]) -> (Vec<u8>, BlobPointer) {
        let mut rest = Vec::new();
        put_fixed32(&mut rest, key_len);
        put_fixed32(&mut rest, stored_len);
        rest.push(kind);
        rest.extend_from_slice(body);
        let mut data = vec![0; HEADER_SIZE as usize];
        put_fixed32(&mut data, mask(crc32c(&rest)));
        data.extend_from_slice(&rest);
        let pointer = BlobPointer {
            file_number: 7,
            offset: HEADER_SIZE,
            size: 4 + rest.len() as u64,
        };
        data.resize(data.len() + FOOTER_SIZE as usize, 0);
        (data, pointer)
    }

    #[test]
    fn pointer_roundtrip() {
        for n in [0, 1, 127, 128, u64::from(u32::MAX), u64::MAX] {
            let p = BlobPointer {
                file_number: n,
                offset: n,
                size: n,
            };
            let mut buf = Vec::new();
            p.encode_to(&mut buf);
            assert!(buf.len() <= BlobPointer::MAX_ENCODED_LEN);
            assert_eq!(BlobPointer::decode(&buf).unwrap(), p);
        }
    }

    #[test]
    fn pointer_rejects_malformed_input() {
        let p = BlobPointer {
            file_number: 300,
            offset: 70_000,
            size: u64::MAX,
        };
        let mut buf = Vec::new();
        p.encode_to(&mut buf);
        for len in 0..buf.len() {
            assert_corrupt(BlobPointer::decode(&buf[..len]));
        }
        buf.push(0);
        assert_corrupt(BlobPointer::decode(&buf));
        assert_corrupt(BlobPointer::decode(&[0xff; 40]));
    }

    #[test]
    fn roundtrip() {
        let big = vec![b'x'; 10_000];
        let entries: &[(&[u8], &[u8])] = &[(b"", b""), (b"a", b"short"), (b"big", &big)];
        for compression in [CompressionType::None, CompressionType::Lz4] {
            let (data, pointers, props) = build(compression, entries);
            for ((k, v), p) in entries.iter().zip(&pointers) {
                assert_eq!(p.file_number, 7);
                assert_eq!(read(&data, p, k).unwrap(), *v);
            }
            let file = Bytes::new(data.clone());
            assert_eq!(read_properties(&file, data.len() as u64).unwrap(), props);
            assert_eq!(props.file_size, data.len() as u64);
            assert_eq!(props.record_count, 3);
            let records: u64 = pointers.iter().map(|p| p.size).sum();
            assert_eq!(props.value_bytes, records - 3 * RECORD_HEADER_SIZE - 4);
        }
    }

    #[test]
    fn compresses_only_when_it_helps() {
        let zeros = vec![0; 4096];
        let (data, p, _) = build(CompressionType::Lz4, &[(b"k", &zeros), (b"s", b"abc")]);
        assert_eq!(data[p[0].offset as usize + 12], 1);
        assert!(p[0].size < 512);
        assert_eq!(data[p[1].offset as usize + 12], 0);
    }

    #[test]
    fn every_bit_flip_in_a_record_is_detected() {
        let value = vec![b'v'; 300];
        for compression in [CompressionType::None, CompressionType::Lz4] {
            let (data, pointers, _) = build(compression, &[(b"key", &value)]);
            let p = pointers[0];
            for byte in p.offset..p.offset + p.size {
                for bit in 0..8 {
                    let mut bad = data.clone();
                    bad[byte as usize] ^= 1 << bit;
                    assert_corrupt(read(&bad, &p, b"key"));
                }
            }
        }
    }

    #[test]
    fn every_bit_flip_in_header_or_footer_is_detected() {
        let (data, _, _) = build(CompressionType::None, &[(b"key", b"value")]);
        let footer_start = data.len() - FOOTER_SIZE as usize;
        for byte in (0..HEADER_SIZE as usize).chain(footer_start..data.len()) {
            for bit in 0..8 {
                let mut bad = data.clone();
                bad[byte] ^= 1 << bit;
                assert_corrupt(read_properties(&Bytes::new(bad), data.len() as u64));
            }
        }
    }

    #[test]
    fn every_truncation_is_detected() {
        let (data, pointers, _) = build(CompressionType::None, &[(b"key", b"value")]);
        let full = data.len() as u64;
        for len in 0..data.len() {
            let short = Bytes::new(data[..len].to_vec());
            // The file lost bytes after its size was recorded.
            assert_corrupt(read_value(&short, full, &pointers[0], b"key"));
            assert_corrupt(read_properties(&short, full));
            assert_eq!(*short.largest_read.lock().unwrap(), 0);
            // The recorded size is itself too small.
            assert_corrupt(read_value(&short, len as u64, &pointers[0], b"key"));
            assert_corrupt(read_properties(&short, len as u64));
        }
    }

    #[test]
    fn bad_pointers_are_rejected_before_reading() {
        let (data, pointers, _) = build(CompressionType::None, &[(b"key", b"value")]);
        let good = pointers[0];
        let len = data.len() as u64;
        for (offset, size) in [
            (0, good.size),
            (HEADER_SIZE - 1, good.size),
            (len, good.size),
            (good.offset, good.size + 1), // runs into the footer
            (good.offset, 0),
            (good.offset, RECORD_HEADER_SIZE + 2), // too short for the key
            (good.offset, u64::MAX),
            (u64::MAX, good.size),
            (u64::MAX, u64::MAX),
        ] {
            let file = Bytes::new(data.clone());
            let p = BlobPointer {
                offset,
                size,
                ..good
            };
            assert_corrupt(read_value(&file, len, &p, b"key"));
            assert_eq!(*file.largest_read.lock().unwrap(), 0, "{p:?}");
        }
    }

    #[test]
    fn oversized_pointer_is_rejected_even_if_the_recorded_size_allows_it() {
        #[derive(Debug)]
        struct Huge;
        impl RandomAccessFile for Huge {
            fn read_exact_at(&self, _: &mut [u8], _: u64) -> Result<()> {
                panic!("must be rejected before reading");
            }
            fn size(&self) -> u64 {
                u64::MAX
            }
        }
        let p = BlobPointer {
            file_number: 7,
            offset: HEADER_SIZE,
            size: 1 << 40,
        };
        assert_corrupt(read_value(&Huge, u64::MAX, &p, b"key"));
    }

    #[test]
    fn wrong_key_is_rejected() {
        let (data, p, _) = build(CompressionType::None, &[(b"key", b"value")]);
        for key in [&b"kez"[..], b"ke", b"", b"key1"] {
            assert_corrupt(read(&data, &p[0], key));
        }
    }

    #[test]
    fn pointer_to_part_of_a_record_is_rejected() {
        let (data, p, _) = build(
            CompressionType::None,
            &[(b"k", &[9; 100]), (b"l", &[8; 100])],
        );
        for (offset, size) in [(p[0].offset + 1, p[0].size), (p[0].offset, p[0].size - 1)] {
            let bad = BlobPointer {
                offset,
                size,
                ..p[0]
            };
            assert_corrupt(read(&data, &bad, b"k"));
        }
    }

    #[test]
    fn wrong_lengths_with_a_valid_checksum_are_rejected() {
        for (key_len, stored_len) in [
            (u32::MAX, u32::MAX),
            (u32::MAX, 5),
            (3, u32::MAX),
            (3, 4),
            (0, 0),
        ] {
            let (data, p) = forged(key_len, stored_len, 0, b"keyvalue");
            assert_corrupt(read(&data, &p, b"key"));
        }
    }

    #[test]
    fn unknown_compression_is_rejected() {
        let (data, p) = forged(3, 5, 2, b"keyvalue");
        assert_corrupt(read(&data, &p, b"key"));
    }

    #[test]
    fn lz4_length_bombs_are_rejected() {
        let claims = |len: u32, payload: &[u8]| {
            let mut body = b"key".to_vec();
            put_fixed32(&mut body, len);
            body.extend_from_slice(payload);
            let (data, p) = forged(3, 4 + payload.len() as u32, 1, &body);
            assert_corrupt(read(&data, &p, b"key"));
        };
        claims(u32::MAX, &[0; 16]);
        claims((64 << 20) + 1, &[0; 16]);
        claims(1 << 20, &[0; 16]); // under the cap, over the expansion ratio
        claims(100, &[0xff; 16]); // plausible length, malformed block
        let (data, p) = forged(3, 2, 1, b"key\x01\x02"); // no room for the length
        assert_corrupt(read(&data, &p, b"key"));
    }
}
