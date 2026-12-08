//! Keeps SSTables open so reads do not reopen files.
//!
//! Phase 1: an unbounded map. Phase 2 bounds it (and evicts tables deleted
//! by compaction) to cap open file handles.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use ferrite_core::Result;
use ferrite_core::fs::FileSystem;
use ferrite_sstable::Table;

use crate::filename::FileKind;

#[derive(Debug)]
pub(crate) struct TableCache {
    fs: Arc<dyn FileSystem>,
    dir: PathBuf,
    tables: Mutex<HashMap<u64, Arc<Table>>>,
}

impl TableCache {
    pub(crate) fn new(fs: Arc<dyn FileSystem>, dir: PathBuf) -> Self {
        TableCache {
            fs,
            dir,
            tables: Mutex::new(HashMap::new()),
        }
    }

    /// Returns the open table for `number`, opening it on first use.
    pub(crate) fn get(&self, number: u64) -> Result<Arc<Table>> {
        if let Some(t) = self.lock().get(&number) {
            return Ok(Arc::clone(t));
        }
        // Open outside the lock; a racing opener just wastes one open.
        let path = self.dir.join(FileKind::Table(number).file_name());
        let table = Table::open(self.fs.open_random_access(&path)?, number)?;
        Ok(Arc::clone(self.lock().entry(number).or_insert(table)))
    }

    /// Forgets a table whose file has been deleted.
    pub(crate) fn evict(&self, number: u64) {
        self.lock().remove(&number);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<u64, Arc<Table>>> {
        self.tables.lock().unwrap_or_else(|e| e.into_inner())
    }
}
