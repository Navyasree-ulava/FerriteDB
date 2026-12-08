//! sled adapter.
//!
//! Durability mapping: sled has no per-write sync option. `Sync` calls
//! `flush()` after every write, which is the only way to get a durability
//! guarantee per acknowledged write. `Buffered` relies on sled's background
//! flusher (every 500 ms by default), so a crash can lose recent writes.

use std::path::Path;

use super::KvEngine;
use crate::{BenchResult, Durability};

pub(super) struct SledEngine {
    db: sled::Db,
    sync: bool,
}

impl SledEngine {
    pub(super) fn open(dir: &Path, durability: Durability) -> BenchResult<Self> {
        let db = sled::Config::new().path(dir.join("sled")).open()?;
        Ok(SledEngine {
            db,
            sync: durability == Durability::Sync,
        })
    }

    fn maybe_sync(&self) -> BenchResult<()> {
        if self.sync {
            self.db.flush()?;
        }
        Ok(())
    }
}

impl KvEngine for SledEngine {
    fn put(&self, key: &[u8], value: &[u8]) -> BenchResult<()> {
        self.db.insert(key, value)?;
        self.maybe_sync()
    }

    fn get(&self, key: &[u8]) -> BenchResult<Option<Vec<u8>>> {
        Ok(self.db.get(key)?.map(|v| v.to_vec()))
    }

    fn delete(&self, key: &[u8]) -> BenchResult<()> {
        self.db.remove(key)?;
        self.maybe_sync()
    }

    fn scan(&self, start: &[u8], limit: usize) -> BenchResult<usize> {
        let mut n = 0;
        for entry in self.db.range(start..).take(limit) {
            let (k, v) = entry?;
            std::hint::black_box((&k[..], &v[..]));
            n += 1;
        }
        Ok(n)
    }

    fn bulk_load(&self, items: &mut dyn Iterator<Item = (Vec<u8>, Vec<u8>)>) -> BenchResult<()> {
        for (k, v) in items {
            self.db.insert(k, v)?;
        }
        self.flush()
    }

    fn flush(&self) -> BenchResult<()> {
        self.db.flush()?;
        Ok(())
    }
}
