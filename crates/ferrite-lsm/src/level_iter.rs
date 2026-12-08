//! Iterates one level below L0, whose files hold disjoint ranges in order.
//! Only the file under the cursor is open, so a scan's cost does not grow
//! with the number of files in the tree.

use std::cmp::Ordering;
use std::sync::Arc;

use ferrite_core::iter::InternalIterator;
use ferrite_core::key::compare_internal_keys;
use ferrite_core::{Error, Result};
use ferrite_sstable::TableIter;

use crate::table_cache::TableCache;
use crate::version_edit::FileMetaData;

/// The caller must keep the version listing `files` alive, so that they are
/// not deleted before they are opened.
#[derive(Debug)]
pub(crate) struct LevelIter {
    files: Vec<Arc<FileMetaData>>,
    tables: Arc<TableCache>,
    /// Position in `files` of `current`.
    index: usize,
    current: Option<TableIter>,
    err: Option<Error>,
}

impl LevelIter {
    pub(crate) fn new(files: Vec<Arc<FileMetaData>>, tables: Arc<TableCache>) -> Self {
        LevelIter {
            files,
            tables,
            index: 0,
            current: None,
            err: None,
        }
    }

    /// Opens the file at `index`, if there is one, and positions it.
    fn open(&mut self, index: usize, position: impl FnOnce(&mut TableIter)) {
        self.index = index;
        self.current = None;
        let Some(file) = self.files.get(index) else {
            return;
        };
        match self.tables.get(file.number) {
            Ok(table) => {
                let mut it = table.iter();
                position(&mut it);
                self.current = Some(it);
            }
            Err(e) => self.err = Some(e),
        }
    }

    /// Moves on from files that have nothing left. A failed file stays put,
    /// so that `status` reports it and no data is silently skipped.
    fn skip_exhausted(&mut self) {
        while self
            .current
            .as_ref()
            .is_some_and(|it| !it.valid() && it.status().is_ok())
        {
            self.open(self.index + 1, |it| it.seek_to_first());
        }
    }
}

impl InternalIterator for LevelIter {
    fn valid(&self) -> bool {
        self.err.is_none() && self.current.as_ref().is_some_and(|it| it.valid())
    }

    fn seek_to_first(&mut self) {
        self.err = None;
        self.open(0, |it| it.seek_to_first());
        self.skip_exhausted();
    }

    fn seek(&mut self, target: &[u8]) {
        self.err = None;
        let index = self.files.partition_point(|f| {
            compare_internal_keys(f.largest.as_bytes(), target) == Ordering::Less
        });
        self.open(index, |it| it.seek(target));
        self.skip_exhausted();
    }

    fn next(&mut self) {
        if let Some(it) = &mut self.current {
            it.next();
        }
        self.skip_exhausted();
    }

    fn key(&self) -> &[u8] {
        self.current
            .as_ref()
            .expect("key() on an invalid iterator")
            .key()
    }

    fn value(&self) -> &[u8] {
        self.current
            .as_ref()
            .expect("value() on an invalid iterator")
            .value()
    }

    fn status(&self) -> Result<()> {
        if let Some(e) = &self.err {
            return Err(e.clone());
        }
        self.current.as_ref().map_or(Ok(()), |it| it.status())
    }
}
