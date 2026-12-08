//! `Db::scan`.

use std::ops::{Bound, RangeBounds};

use ferrite_core::Result;

use crate::db::Db;
use crate::db_iter::DbIterator;
use crate::merge::{BoxedIter, MergingIterator};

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
        let (seq, view) = self.read_view();
        let mut children: Vec<BoxedIter> = vec![Box::new(view.mem.iter())];
        if let Some(imm) = &view.imm {
            children.push(Box::new(imm.iter()));
        }
        for f in view.version.files.iter().flatten() {
            children.push(Box::new(self.tables.get(f.number)?.iter()));
        }
        let merged = MergingIterator::new(children);
        let (start, end) = (owned(range.start_bound()), owned(range.end_bound()));
        Ok(DbIterator::new(merged, view, seq, start, end))
    }
}
