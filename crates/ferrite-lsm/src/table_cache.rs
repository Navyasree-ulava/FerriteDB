//! Keeps recently used SSTables open so reads do not reopen files.
//!
//! At most `capacity` tables are cached; the least recently used one is
//! dropped to make room. An iterator keeps its own table open regardless, so
//! open files can exceed the capacity by the number in use.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use ferrite_core::Result;
use ferrite_core::fs::FileSystem;
use ferrite_sstable::{BlockCache, Table};

use crate::filename::FileKind;

#[derive(Debug)]
pub(crate) struct TableCache {
    fs: Arc<dyn FileSystem>,
    dir: PathBuf,
    capacity: usize,
    state: Mutex<State>,
    blocks: Option<Arc<BlockCache>>,
}

#[derive(Debug, Default)]
struct State {
    /// File number to table and the tick of its last use.
    tables: HashMap<u64, (Arc<Table>, u64)>,
    tick: u64,
}

impl State {
    fn touch(&mut self, number: u64) -> Option<Arc<Table>> {
        self.tick += 1;
        let (table, used) = self.tables.get_mut(&number)?;
        *used = self.tick;
        Some(Arc::clone(table))
    }
}

impl TableCache {
    pub(crate) fn new(
        fs: Arc<dyn FileSystem>,
        dir: PathBuf,
        capacity: usize,
        blocks: Option<Arc<BlockCache>>,
    ) -> Self {
        TableCache {
            fs,
            dir,
            capacity: capacity.max(1),
            state: Mutex::default(),
            blocks,
        }
    }

    /// Returns the open table for `number`, opening it if necessary.
    pub(crate) fn get(&self, number: u64) -> Result<Arc<Table>> {
        if let Some(t) = self.lock().touch(number) {
            return Ok(t);
        }
        // Open outside the lock; a racing opener just wastes one open.
        let path = self.dir.join(FileKind::Table(number).file_name());
        let file = self.fs.open_random_access(&path)?;
        let table = Table::open_cached(file, number, self.blocks.clone())?;
        let mut state = self.lock();
        if let Some(t) = state.touch(number) {
            return Ok(t);
        }
        // A linear search for the oldest is cheap next to opening a file.
        while state.tables.len() >= self.capacity {
            let oldest = state.tables.iter().min_by_key(|(_, (_, used))| *used);
            let Some(&oldest) = oldest.map(|(n, _)| n) else {
                break;
            };
            state.tables.remove(&oldest);
        }
        let tick = state.tick;
        state.tables.insert(number, (Arc::clone(&table), tick));
        Ok(table)
    }

    /// Forgets a table whose file has been deleted.
    pub(crate) fn evict(&self, number: u64) {
        self.lock().tables.remove(&number);
    }

    /// The data block cache shared by the tables.
    pub(crate) fn block_cache(&self) -> Option<&BlockCache> {
        self.blocks.as_deref()
    }

    /// File numbers of the cached tables.
    #[cfg(test)]
    pub(crate) fn cached(&self) -> Vec<u64> {
        let mut numbers: Vec<u64> = self.lock().tables.keys().copied().collect();
        numbers.sort_unstable();
        numbers
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrite_core::fs::MemFs;
    use ferrite_core::{InternalKey, SeqNo, ValueKind};
    use ferrite_sstable::{TableBuilder, TableOptions};
    use std::path::Path;

    #[test]
    fn stays_within_capacity_evicting_the_least_recently_used() {
        let fs = Arc::new(MemFs::new());
        let dir = Path::new("/db");
        fs.create_dir_all(dir).unwrap();
        for n in 1..=4 {
            let file = fs
                .create(&dir.join(FileKind::Table(n).file_name()))
                .unwrap();
            let mut b = TableBuilder::new(file, TableOptions::default());
            let key = InternalKey::new(b"k", SeqNo::new(n).unwrap(), ValueKind::Put);
            b.add(key.as_bytes(), b"v").unwrap();
            b.finish().unwrap();
        }
        let cache = TableCache::new(fs, dir.to_path_buf(), 2, None);
        cache.get(1).unwrap();
        cache.get(2).unwrap();
        cache.get(1).unwrap();
        cache.get(3).unwrap();
        assert_eq!(cache.cached(), [1, 3], "2 was used least recently");
        cache.get(4).unwrap();
        assert_eq!(cache.cached(), [3, 4]);
        cache.evict(3);
        assert_eq!(cache.cached(), [4]);
        assert!(cache.get(9).is_err(), "missing file");
    }
}
