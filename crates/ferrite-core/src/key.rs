//! Internal key layout: how user keys are versioned for MVCC.
//!
//! Every entry stored in a memtable or SSTable is keyed by an *internal key*:
//!
//! ```text
//! +----------------------+--------------------------------------+
//! | user key (n bytes)   | trailer: fixed64 LE (seqno << 8|kind) |
//! +----------------------+--------------------------------------+
//! ```
//!
//! Internal keys sort by user key **ascending**, then by trailer
//! **descending**, so the newest version of a key comes first. A read at
//! snapshot `s` seeks to `(user_key, s, ValueKind::SEEK)` and takes the first
//! entry with the same user key: by construction that is the newest version
//! visible at `s`. This is how MVCC works without a separate version store.

use std::cmp::Ordering;
use std::fmt;

use crate::coding::decode_fixed64;

/// Length of the trailer appended to every user key.
pub const TRAILER_LEN: usize = 8;

/// A monotonically increasing sequence number assigned to every write.
///
/// Only the low 56 bits are usable; the top 8 bits of the trailer hold the
/// [`ValueKind`].
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct SeqNo(u64);

impl SeqNo {
    /// The zero sequence number; no write is ever assigned it.
    pub const ZERO: SeqNo = SeqNo(0);
    /// The largest representable sequence number.
    pub const MAX: SeqNo = SeqNo((1 << 56) - 1);

    /// Creates a sequence number, returning `None` if it exceeds [`SeqNo::MAX`].
    pub const fn new(v: u64) -> Option<SeqNo> {
        if v <= Self::MAX.0 {
            Some(SeqNo(v))
        } else {
            None
        }
    }

    /// The raw value.
    pub const fn get(self) -> u64 {
        self.0
    }

    /// The next sequence number, or `None` on exhaustion.
    pub const fn next(self) -> Option<SeqNo> {
        SeqNo::new(self.0 + 1)
    }
}

impl fmt::Debug for SeqNo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "#{}", self.0)
    }
}

/// What kind of entry an internal key refers to.
///
/// The numeric values are part of the on-disk format and must never change.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[repr(u8)]
pub enum ValueKind {
    /// A tombstone: the key was deleted at this sequence number.
    Delete = 0,
    /// A regular value.
    Put = 1,
    /// A pointer to a value stored in a blob file (key-value separation).
    /// Only tables hold this kind: the WAL and memtables never do.
    BlobIndex = 2,
}

impl ValueKind {
    /// The kind used when building a seek key. It must be the numerically
    /// largest kind so that, for equal sequence numbers, the seek key sorts
    /// before every real entry. Seek keys are never stored, so this can move
    /// to whichever kind is newest.
    pub const SEEK: ValueKind = ValueKind::BlobIndex;
}

impl TryFrom<u8> for ValueKind {
    type Error = u8;

    fn try_from(v: u8) -> Result<Self, u8> {
        match v {
            0 => Ok(ValueKind::Delete),
            1 => Ok(ValueKind::Put),
            2 => Ok(ValueKind::BlobIndex),
            other => Err(other),
        }
    }
}

/// Packs a sequence number and kind into a trailer.
#[inline]
pub const fn pack_trailer(seq: SeqNo, kind: ValueKind) -> u64 {
    (seq.0 << 8) | kind as u64
}

/// Splits a trailer into its sequence number and kind.
#[inline]
pub fn unpack_trailer(trailer: u64) -> Option<(SeqNo, ValueKind)> {
    let kind = ValueKind::try_from((trailer & 0xff) as u8).ok()?;
    Some((SeqNo(trailer >> 8), kind))
}

/// A borrowed, decoded view of an encoded internal key.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ParsedInternalKey<'a> {
    /// The key as supplied by the user.
    pub user_key: &'a [u8],
    /// Sequence number of the write.
    pub seqno: SeqNo,
    /// Whether this is a value or a tombstone.
    pub kind: ValueKind,
}

impl<'a> ParsedInternalKey<'a> {
    /// Decodes an encoded internal key. Returns `None` if it is too short or
    /// carries an unknown kind.
    pub fn parse(encoded: &'a [u8]) -> Option<Self> {
        let split = encoded.len().checked_sub(TRAILER_LEN)?;
        let (user_key, trailer) = encoded.split_at(split);
        let (seqno, kind) = unpack_trailer(decode_fixed64(trailer)?)?;
        Some(ParsedInternalKey {
            user_key,
            seqno,
            kind,
        })
    }
}

/// Appends the encoding of `(user_key, seq, kind)` to `dst`.
#[inline]
pub fn encode_internal_key(dst: &mut Vec<u8>, user_key: &[u8], seq: SeqNo, kind: ValueKind) {
    dst.reserve(user_key.len() + TRAILER_LEN);
    dst.extend_from_slice(user_key);
    dst.extend_from_slice(&pack_trailer(seq, kind).to_le_bytes());
}

/// The encoded key a point lookup seeks to, the same bytes as
/// [`InternalKey::for_lookup`] but held inline when the user key is short, so
/// that building one per read does not allocate.
#[doc(hidden)]
#[derive(Debug)]
pub struct LookupKey(LookupRepr);

#[derive(Debug)]
enum LookupRepr {
    Inline { buf: [u8; 64], len: usize },
    Heap(InternalKey),
}

impl LookupKey {
    /// Encodes the lookup key for reading `user_key` as of `seq`.
    #[inline]
    pub fn new(user_key: &[u8], seq: SeqNo) -> Self {
        let len = user_key.len() + TRAILER_LEN;
        let mut buf = [0; 64];
        if len > buf.len() {
            return LookupKey(LookupRepr::Heap(InternalKey::for_lookup(user_key, seq)));
        }
        buf[..user_key.len()].copy_from_slice(user_key);
        buf[user_key.len()..len].copy_from_slice(&pack_trailer(seq, ValueKind::SEEK).to_le_bytes());
        LookupKey(LookupRepr::Inline { buf, len })
    }

    /// The encoded bytes.
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        match &self.0 {
            LookupRepr::Inline { buf, len } => &buf[..*len],
            LookupRepr::Heap(key) => key.as_bytes(),
        }
    }
}

/// Compares two encoded internal keys: user key ascending, trailer descending.
///
/// Inputs shorter than [`TRAILER_LEN`] are treated as bare user keys with a
/// zero trailer, so the comparison is total and never panics.
#[inline]
pub fn compare_internal_keys(a: &[u8], b: &[u8]) -> Ordering {
    let (ua, ta) = split_trailer(a);
    let (ub, tb) = split_trailer(b);
    ua.cmp(ub).then_with(|| tb.cmp(&ta))
}

#[inline]
fn split_trailer(k: &[u8]) -> (&[u8], u64) {
    match k.len().checked_sub(TRAILER_LEN) {
        Some(split) => (&k[..split], decode_fixed64(&k[split..]).unwrap_or(0)),
        None => (k, 0),
    }
}

/// An owned, encoded internal key.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct InternalKey(Vec<u8>);

impl InternalKey {
    /// Encodes a new internal key.
    pub fn new(user_key: &[u8], seq: SeqNo, kind: ValueKind) -> Self {
        let mut buf = Vec::with_capacity(user_key.len() + TRAILER_LEN);
        encode_internal_key(&mut buf, user_key, seq, kind);
        InternalKey(buf)
    }

    /// The key a point lookup seeks to in order to read `user_key` as of `seq`.
    pub fn for_lookup(user_key: &[u8], seq: SeqNo) -> Self {
        Self::new(user_key, seq, ValueKind::SEEK)
    }

    /// Wraps already-encoded bytes after validating them.
    pub fn from_encoded(bytes: Vec<u8>) -> crate::Result<Self> {
        if ParsedInternalKey::parse(&bytes).is_none() {
            return Err(crate::Error::corruption("malformed internal key"));
        }
        Ok(InternalKey(bytes))
    }

    /// The encoded bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Decoded view. Infallible because construction validated the bytes.
    pub fn parsed(&self) -> ParsedInternalKey<'_> {
        ParsedInternalKey::parse(&self.0).expect("InternalKey invariant: always well-formed")
    }

    /// The user-visible part of the key.
    pub fn user_key(&self) -> &[u8] {
        &self.0[..self.0.len() - TRAILER_LEN]
    }
}

impl Ord for InternalKey {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_internal_keys(&self.0, &other.0)
    }
}

impl PartialOrd for InternalKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Debug for InternalKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let p = self.parsed();
        write!(
            f,
            "{:?}@{:?}:{:?}",
            p.user_key.escape_ascii().to_string(),
            p.seqno,
            p.kind
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lookup_key_matches_internal_key() {
        for len in 0..=130 {
            let user_key = vec![0xab; len];
            for seq in [SeqNo::ZERO, SeqNo(12345), SeqNo::MAX] {
                let key = LookupKey::new(&user_key, seq);
                assert_eq!(
                    key.as_bytes(),
                    InternalKey::for_lookup(&user_key, seq).as_bytes()
                );
                let inline = matches!(key.0, LookupRepr::Inline { .. });
                assert_eq!(inline, len + TRAILER_LEN <= 64);
            }
        }
    }

    fn seq(v: u64) -> SeqNo {
        SeqNo::new(v).unwrap()
    }

    #[test]
    fn seqno_bounds() {
        assert!(SeqNo::new(1 << 56).is_none());
        assert_eq!(SeqNo::MAX.next(), None);
        assert_eq!(SeqNo::ZERO.next(), Some(seq(1)));
    }

    #[test]
    fn trailer_roundtrip() {
        for kind in [ValueKind::Delete, ValueKind::Put, ValueKind::BlobIndex] {
            for s in [SeqNo::ZERO, seq(42), SeqNo::MAX] {
                assert_eq!(unpack_trailer(pack_trailer(s, kind)), Some((s, kind)));
            }
        }
        assert_eq!(unpack_trailer(0x07), None, "unknown kind");
        let largest = [ValueKind::Delete, ValueKind::Put, ValueKind::BlobIndex]
            .into_iter()
            .max();
        assert_eq!(
            largest,
            Some(ValueKind::SEEK),
            "SEEK must be the largest kind"
        );
    }

    #[test]
    fn parse_roundtrip() {
        let k = InternalKey::new(b"apple", seq(7), ValueKind::Put);
        let p = k.parsed();
        assert_eq!(p.user_key, b"apple");
        assert_eq!(p.seqno, seq(7));
        assert_eq!(p.kind, ValueKind::Put);
        assert_eq!(k.user_key(), b"apple");

        assert!(ParsedInternalKey::parse(b"short").is_none());
        assert!(InternalKey::from_encoded(b"short".to_vec()).is_err());
        assert!(InternalKey::from_encoded(k.as_bytes().to_vec()).is_ok());
    }

    #[test]
    fn ordering_newest_first_within_user_key() {
        let mut keys = [
            InternalKey::new(b"b", seq(1), ValueKind::Put),
            InternalKey::new(b"a", seq(1), ValueKind::Put),
            InternalKey::new(b"a", seq(9), ValueKind::Delete),
            InternalKey::new(b"a", seq(5), ValueKind::Put),
            InternalKey::new(b"ab", seq(100), ValueKind::Put),
        ];
        keys.sort();
        let order: Vec<(&[u8], u64)> = keys
            .iter()
            .map(|k| (k.user_key(), k.parsed().seqno.get()))
            .collect();
        assert_eq!(
            order,
            vec![
                (&b"a"[..], 9),
                (&b"a"[..], 5),
                (&b"a"[..], 1),
                (&b"ab"[..], 100),
                (&b"b"[..], 1)
            ]
        );
    }

    #[test]
    fn lookup_key_sorts_before_visible_versions() {
        let lookup = InternalKey::for_lookup(b"k", seq(5));
        let at5_put = InternalKey::new(b"k", seq(5), ValueKind::Put);
        let at5_del = InternalKey::new(b"k", seq(5), ValueKind::Delete);
        let at6 = InternalKey::new(b"k", seq(6), ValueKind::Put);
        assert!(lookup <= at5_put);
        assert!(lookup < at5_del);
        assert!(
            at6 < lookup,
            "versions newer than the snapshot sort before the seek key"
        );
    }

    #[test]
    fn compare_is_total_on_short_input() {
        assert_eq!(compare_internal_keys(b"", b""), Ordering::Equal);
        assert_eq!(compare_internal_keys(b"a", b"b"), Ordering::Less);
    }
}
