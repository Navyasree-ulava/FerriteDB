//! `Db::scan`, and scans at a snapshot.

use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

use ferrite_core::{Result, SeqNo};

use crate::db::{Db, DbInner};
use crate::db_iter::DbIterator;
use crate::level_iter::LevelIter;
use crate::merge::{BoxedIter, MergingIterator};
use crate::super_version::SuperVersion;

fn owned(b: Bound<&impl AsRef<[u8]>>) -> Bound<Vec<u8>> {
    match b {
        Bound::Included(k) => Bound::Included(k.as_ref().to_vec()),
        Bound::Excluded(k) => Bound::Excluded(k.as_ref().to_vec()),
        Bound::Unbounded => Bound::Unbounded,
    }
}

impl Db {
    /// Iterates the keys in `range` in order, as of now. Writes made after
    /// the call are not visible to the iterator.
    pub fn scan<K: AsRef<[u8]>>(&self, range: impl RangeBounds<K>) -> Result<DbIterator> {
        // An owned `Arc`: the iterator keeps the SuperVersion alive.
        let (sv, seq) = self.inner.super_version_full();
        self.inner.scan_at(sv, seq, range)
    }
}

impl DbInner {
    /// Iterates `range` in `sv` as of `seq`. Either `sv` was loaded before
    /// `seq` (see [`crate::super_version`]), or `seq` belongs to a registered
    /// snapshot (see [`crate::snapshot`]). Once built, the iterator depends
    /// on nothing but `sv` and the table and blob caches.
    pub(crate) fn scan_at<K: AsRef<[u8]>>(
        &self,
        sv: Arc<SuperVersion>,
        seq: SeqNo,
        range: impl RangeBounds<K>,
    ) -> Result<DbIterator> {
        // Only the SuperVersion and the table cache: an iterator does not
        // keep the database (or its LOCK) alive after the `Db` is dropped.
        let mut children: Vec<BoxedIter> = vec![Box::new(sv.mem.iter())];
        for imm in &sv.imms {
            children.push(Box::new(imm.iter()));
        }
        // L0 files overlap and need an iterator each; every other level is
        // one iterator that opens files as the scan reaches them.
        for f in &sv.version.files[0] {
            children.push(Box::new(self.tables.get(f.number)?.iter()));
        }
        for level in sv.version.files[1..].iter().filter(|l| !l.is_empty()) {
            let tables = Arc::clone(&self.tables);
            children.push(Box::new(LevelIter::new(level.clone(), tables)));
        }
        let merged = MergingIterator::new(children);
        let (start, end) = (owned(range.start_bound()), owned(range.end_bound()));
        let blobs = Arc::clone(&self.blobs);
        Ok(DbIterator::new(merged, sv, blobs, seq, start, end))
    }
}
