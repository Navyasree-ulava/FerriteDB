//! Atomic groups of writes and their on-disk encoding.
//!
//! A batch is stored already encoded, because that encoding is exactly the
//! WAL record payload:
//!
//! ```text
//! base_seq: fixed64 | count: fixed32 | entry*
//! entry := kind: u8 | key: len-prefixed | value: len-prefixed (Put only)
//! ```
//!
//! Entry `i` is applied with sequence number `base_seq + i`.

use ferrite_core::coding::{
    decode_fixed32, decode_fixed64, decode_length_prefixed, put_length_prefixed, varint_len,
};
use ferrite_core::{Error, Result, SeqNo, ValueKind};

const HEADER: usize = 12;

/// One operation in a [`WriteBatch`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum BatchEntry<'a> {
    /// Set `key` to `value`.
    Put {
        /// The key.
        key: &'a [u8],
        /// The value.
        value: &'a [u8],
    },
    /// Remove `key`.
    Delete {
        /// The key.
        key: &'a [u8],
    },
}

/// A group of writes applied atomically: after a crash, either all of them
/// are visible or none are. Later operations on the same key win.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct WriteBatch {
    rep: Vec<u8>,
}

impl Default for WriteBatch {
    fn default() -> Self {
        WriteBatch {
            rep: vec![0; HEADER],
        }
    }
}

impl WriteBatch {
    /// Creates an empty batch.
    pub fn new() -> Self {
        Self::default()
    }

    /// A batch holding one put, in a single allocation of its exact size.
    pub(crate) fn single_put(key: &[u8], value: &[u8]) -> Self {
        let mut b = Self::with_entry_bytes(prefixed_len(key) + prefixed_len(value));
        b.put(key, value);
        b
    }

    /// A batch holding one delete, in a single allocation of its exact size.
    pub(crate) fn single_delete(key: &[u8]) -> Self {
        let mut b = Self::with_entry_bytes(prefixed_len(key));
        b.delete(key);
        b
    }

    /// An empty batch with room for one entry whose fields take `fields` bytes.
    fn with_entry_bytes(fields: usize) -> Self {
        let mut rep = Vec::with_capacity(HEADER + 1 + fields);
        rep.resize(HEADER, 0);
        WriteBatch { rep }
    }

    /// Queues a put.
    pub fn put(&mut self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> &mut Self {
        self.rep.push(ValueKind::Put as u8);
        put_length_prefixed(&mut self.rep, key.as_ref());
        put_length_prefixed(&mut self.rep, value.as_ref());
        self.bump_count();
        self
    }

    /// Queues a delete.
    pub fn delete(&mut self, key: impl AsRef<[u8]>) -> &mut Self {
        self.rep.push(ValueKind::Delete as u8);
        put_length_prefixed(&mut self.rep, key.as_ref());
        self.bump_count();
        self
    }

    fn bump_count(&mut self) {
        let n = self.len() as u32 + 1;
        self.rep[8..12].copy_from_slice(&n.to_le_bytes());
    }

    /// Appends `other`'s operations after this batch's, keeping this batch's
    /// sequence number. The write path merges a commit group this way, so
    /// the group is one ordinary batch in the WAL.
    pub fn append(&mut self, other: &WriteBatch) -> &mut Self {
        let n = u32::try_from(self.len() + other.len()).expect("batch entry count fits in u32");
        self.rep.extend_from_slice(&other.rep[HEADER..]);
        self.rep[8..12].copy_from_slice(&n.to_le_bytes());
        self
    }

    /// Number of queued operations.
    pub fn len(&self) -> usize {
        decode_fixed32(&self.rep[8..]).expect("header present") as usize
    }

    /// Whether the batch is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Encoded size in bytes, a proxy for memtable growth.
    pub fn approximate_bytes(&self) -> usize {
        self.rep.len()
    }

    /// Removes all operations, keeping the allocation.
    pub fn clear(&mut self) {
        self.rep.truncate(HEADER);
        self.rep[..HEADER].fill(0);
    }

    /// Sequence number of the first entry (set by the write path).
    pub fn sequence(&self) -> SeqNo {
        let raw = decode_fixed64(&self.rep).expect("header present");
        SeqNo::new(raw).unwrap_or(SeqNo::MAX)
    }

    /// Assigns the sequence number of the first entry.
    pub fn set_sequence(&mut self, seq: SeqNo) {
        self.rep[..8].copy_from_slice(&seq.get().to_le_bytes());
    }

    /// The encoded batch, as written to the WAL.
    pub fn encoded(&self) -> &[u8] {
        &self.rep
    }

    /// Validates and wraps an encoded batch (from WAL replay).
    pub fn from_encoded(rep: Vec<u8>) -> Result<Self> {
        if rep.len() < HEADER {
            return Err(Error::corruption("write batch shorter than its header"));
        }
        if SeqNo::new(decode_fixed64(&rep).expect("length checked")).is_none() {
            return Err(Error::corruption(
                "write batch sequence number out of range",
            ));
        }
        let declared = decode_fixed32(&rep[8..]).expect("length checked") as usize;
        let mut pos = HEADER;
        let mut found = 0;
        while pos < rep.len() {
            pos += decode_entry(&rep[pos..])?.1;
            found += 1;
        }
        if found != declared {
            return Err(Error::corruption(
                "write batch count does not match its entries",
            ));
        }
        Ok(WriteBatch { rep })
    }

    /// The operations in order.
    pub fn iter(&self) -> impl Iterator<Item = BatchEntry<'_>> {
        let mut pos = HEADER;
        std::iter::from_fn(move || {
            if pos >= self.rep.len() {
                return None;
            }
            // Batches are valid by construction (builder or `from_encoded`).
            let (entry, n) = decode_entry(&self.rep[pos..]).expect("validated batch");
            pos += n;
            Some(entry)
        })
    }
}

/// Encoded size of one length-prefixed field.
fn prefixed_len(data: &[u8]) -> usize {
    varint_len(data.len() as u64) + data.len()
}

fn decode_entry(src: &[u8]) -> Result<(BatchEntry<'_>, usize)> {
    let bad = || Error::corruption("malformed write batch entry");
    let kind = ValueKind::try_from(*src.first().ok_or_else(bad)?).map_err(|_| bad())?;
    let (key, n) = decode_length_prefixed(&src[1..]).ok_or_else(bad)?;
    match kind {
        ValueKind::Delete => Ok((BatchEntry::Delete { key }, 1 + n)),
        ValueKind::Put => {
            let (value, m) = decode_length_prefixed(&src[1 + n..]).ok_or_else(bad)?;
            Ok((BatchEntry::Put { key, value }, 1 + n + m))
        }
        // Value pointers exist only in tables.
        ValueKind::BlobIndex => Err(bad()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_encodes_and_decodes() {
        let mut b = WriteBatch::new();
        assert!(b.is_empty());
        b.put("k1", "v1").delete("k2").put(b"k3", [0u8; 10]);
        b.set_sequence(SeqNo::new(100).unwrap());
        assert_eq!(b.len(), 3);
        assert_eq!(b.sequence().get(), 100);

        let decoded = WriteBatch::from_encoded(b.encoded().to_vec()).unwrap();
        assert_eq!(decoded, b);
        let entries: Vec<_> = decoded.iter().collect();
        assert_eq!(
            entries,
            vec![
                BatchEntry::Put {
                    key: b"k1",
                    value: b"v1"
                },
                BatchEntry::Delete { key: b"k2" },
                BatchEntry::Put {
                    key: b"k3",
                    value: &[0u8; 10]
                },
            ]
        );

        b.clear();
        assert!(b.is_empty());
        assert_eq!(b.iter().count(), 0);
    }

    #[test]
    fn single_entry_batches_are_allocated_once() {
        for len in [0, 1, 127, 128, 20_000] {
            let (key, value) = (vec![b'k'; len], vec![b'v'; len + 1]);
            let put = WriteBatch::single_put(&key, &value);
            let mut want = WriteBatch::new();
            want.put(&key, &value);
            assert_eq!(put, want);
            assert_eq!(put.rep.capacity(), put.rep.len());

            let delete = WriteBatch::single_delete(&key);
            let mut want = WriteBatch::new();
            want.delete(&key);
            assert_eq!(delete, want);
            assert_eq!(delete.rep.capacity(), delete.rep.len());
        }
    }

    #[test]
    fn append_concatenates_entries_and_keeps_the_sequence() {
        let mut a = WriteBatch::new();
        a.put("k1", "v1");
        a.set_sequence(SeqNo::new(7).unwrap());
        let mut b = WriteBatch::new();
        b.delete("k2").put("k3", "v3");
        b.set_sequence(SeqNo::new(99).unwrap());
        a.append(&b).append(&WriteBatch::new());

        assert_eq!(a.len(), 3);
        assert_eq!(a.sequence().get(), 7);
        let decoded = WriteBatch::from_encoded(a.encoded().to_vec()).unwrap();
        let entries: Vec<_> = decoded.iter().collect();
        assert_eq!(
            entries,
            vec![
                BatchEntry::Put {
                    key: b"k1",
                    value: b"v1"
                },
                BatchEntry::Delete { key: b"k2" },
                BatchEntry::Put {
                    key: b"k3",
                    value: b"v3"
                },
            ]
        );
    }

    #[test]
    fn rejects_malformed_encodings() {
        let mut b = WriteBatch::new();
        b.put("key", "value").delete("gone");
        let good = b.encoded().to_vec();

        assert!(
            WriteBatch::from_encoded(good[..5].to_vec()).is_err(),
            "short header"
        );
        for cut in HEADER + 1..good.len() {
            assert!(
                WriteBatch::from_encoded(good[..cut].to_vec()).is_err(),
                "truncated at {cut}"
            );
        }
        let mut wrong_count = good.clone();
        wrong_count[8] = 3;
        assert!(WriteBatch::from_encoded(wrong_count).is_err());
        let mut bad_kind = good.clone();
        bad_kind[HEADER] = 9;
        assert!(WriteBatch::from_encoded(bad_kind).is_err());
        let mut bad_seq = good;
        bad_seq[7] = 0xff; // seqno >= 2^56
        assert!(WriteBatch::from_encoded(bad_seq).is_err());
    }
}
