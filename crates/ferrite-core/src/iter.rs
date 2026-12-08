//! The iterator interface shared by every sorted source of entries.
//!
//! Memtables, SSTable blocks, whole tables and the merging iterator all
//! expose entries keyed by encoded internal keys
//! (see [`key`](crate::key)) through [`InternalIterator`], so they compose:
//! a database scan is a merge of iterators over memtables and tables.

use std::cmp::Ordering;

use crate::Result;
use crate::key::compare_internal_keys;

/// A cursor over entries sorted by [`compare_internal_keys`].
///
/// The cursor starts unpositioned. After any positioning call, [`valid`]
/// says whether it rests on an entry. If an error occurs (for example a
/// checksum failure while loading a block), the iterator becomes invalid and
/// [`status`] returns the error; callers must check `status` when iteration
/// ends to tell "end of data" from "failed".
///
/// [`valid`]: InternalIterator::valid
/// [`status`]: InternalIterator::status
pub trait InternalIterator {
    /// Whether the cursor is positioned on an entry.
    fn valid(&self) -> bool;
    /// Positions at the first entry.
    fn seek_to_first(&mut self);
    /// Positions at the first entry whose key is `>= target` (an encoded
    /// internal key).
    fn seek(&mut self, target: &[u8]);
    /// Advances to the next entry. Requires `valid()`.
    fn next(&mut self);
    /// The current entry's encoded internal key. Requires `valid()`.
    fn key(&self) -> &[u8];
    /// The current entry's value. Requires `valid()`.
    fn value(&self) -> &[u8];
    /// The first error encountered, if any.
    fn status(&self) -> Result<()>;
}

impl<I: InternalIterator + ?Sized> InternalIterator for Box<I> {
    fn valid(&self) -> bool {
        (**self).valid()
    }
    fn seek_to_first(&mut self) {
        (**self).seek_to_first()
    }
    fn seek(&mut self, target: &[u8]) {
        (**self).seek(target)
    }
    fn next(&mut self) {
        (**self).next()
    }
    fn key(&self) -> &[u8] {
        (**self).key()
    }
    fn value(&self) -> &[u8] {
        (**self).value()
    }
    fn status(&self) -> Result<()> {
        (**self).status()
    }
}

/// An iterator over an in-memory vector of entries. Used as a reference
/// implementation in tests and for small, already-sorted inputs.
#[derive(Debug, Clone)]
pub struct VecIter {
    entries: Vec<(Vec<u8>, Vec<u8>)>,
    pos: usize,
}

impl VecIter {
    /// Builds an iterator, sorting `entries` by internal key order.
    pub fn new(mut entries: Vec<(Vec<u8>, Vec<u8>)>) -> Self {
        entries.sort_by(|a, b| compare_internal_keys(&a.0, &b.0));
        let pos = entries.len();
        VecIter { entries, pos }
    }
}

impl InternalIterator for VecIter {
    fn valid(&self) -> bool {
        self.pos < self.entries.len()
    }

    fn seek_to_first(&mut self) {
        self.pos = 0;
    }

    fn seek(&mut self, target: &[u8]) {
        self.pos = self
            .entries
            .partition_point(|(k, _)| compare_internal_keys(k, target) == Ordering::Less);
    }

    fn next(&mut self) {
        debug_assert!(self.valid());
        self.pos += 1;
    }

    fn key(&self) -> &[u8] {
        &self.entries[self.pos].0
    }

    fn value(&self) -> &[u8] {
        &self.entries[self.pos].1
    }

    fn status(&self) -> Result<()> {
        Ok(())
    }
}

/// Drains an iterator from its current position into a vector, then checks
/// its status. Convenient in tests.
pub fn collect_remaining(it: &mut dyn InternalIterator) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut out = Vec::new();
    while it.valid() {
        out.push((it.key().to_vec(), it.value().to_vec()));
        it.next();
    }
    it.status()?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{InternalKey, SeqNo, ValueKind};

    fn ik(k: &str, s: u64) -> Vec<u8> {
        InternalKey::new(k.as_bytes(), SeqNo::new(s).unwrap(), ValueKind::Put)
            .as_bytes()
            .to_vec()
    }

    #[test]
    fn vec_iter_orders_and_seeks() {
        let mut it = VecIter::new(vec![
            (ik("b", 1), b"b1".to_vec()),
            (ik("a", 1), b"a1".to_vec()),
            (ik("a", 5), b"a5".to_vec()),
        ]);
        assert!(!it.valid(), "starts unpositioned");
        it.seek_to_first();
        let all = collect_remaining(&mut it).unwrap();
        let values: Vec<&[u8]> = all.iter().map(|(_, v)| v.as_slice()).collect();
        assert_eq!(values, vec![&b"a5"[..], b"a1", b"b1"]);

        // Seeking to ("a", 3) skips the newer version a@5.
        it.seek(&ik("a", 3));
        assert_eq!(it.value(), b"a1");
        it.seek(&ik("c", 1));
        assert!(!it.valid());
    }

    #[test]
    fn boxed_iterators_delegate() {
        let mut it: Box<dyn InternalIterator> = Box::new(VecIter::new(vec![(ik("x", 1), vec![])]));
        it.seek_to_first();
        assert!(it.valid());
        it.next();
        assert!(!it.valid());
        assert!(it.status().is_ok());
    }
}
