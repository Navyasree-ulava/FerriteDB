//! FerriteDB adapter.
//!
//! Durability mapping: `Sync` -> `Durability::Sync`, `Buffered` ->
//! `Durability::Buffered`.
//!
//! `flush` writes the memtable to a table, because FerriteDB has no public
//! call that only syncs the WAL. This is more work than a log sync, and it is
//! included in the final-flush time, disk usage and write amplification.
//! Since flush and compaction moved to background threads, `Db::flush` waits
//! for the memtable flush only, not for compactions it triggers.

use std::path::Path;

use ferritedb::{Db, Options, WriteBatch};

use super::KvEngine;
use crate::{BenchResult, Durability};

const LOAD_BATCH: usize = 10_000;

pub(super) struct FerriteEngine {
    db: Db,
}

impl FerriteEngine {
    pub(super) fn open(dir: &Path, durability: Durability) -> BenchResult<Self> {
        let mut options = Options::default();
        options.durability = match durability {
            Durability::Sync => ferritedb::Durability::Sync,
            Durability::Buffered => ferritedb::Durability::Buffered,
        };
        Ok(FerriteEngine {
            db: Db::open(dir.join("ferritedb"), options)?,
        })
    }
}

impl KvEngine for FerriteEngine {
    fn put(&self, key: &[u8], value: &[u8]) -> BenchResult<()> {
        Ok(self.db.put(key, value)?)
    }

    fn get(&self, key: &[u8]) -> BenchResult<Option<Vec<u8>>> {
        Ok(self.db.get(key)?)
    }

    fn delete(&self, key: &[u8]) -> BenchResult<()> {
        Ok(self.db.delete(key)?)
    }

    fn scan(&self, start: &[u8], limit: usize) -> BenchResult<usize> {
        let mut n = 0;
        for entry in self.db.scan(start..)?.take(limit) {
            std::hint::black_box(entry?);
            n += 1;
        }
        Ok(n)
    }

    fn bulk_load(&self, items: &mut dyn Iterator<Item = (Vec<u8>, Vec<u8>)>) -> BenchResult<()> {
        let mut batch = WriteBatch::new();
        for (k, v) in items {
            batch.put(k, v);
            if batch.len() == LOAD_BATCH {
                self.db.write_with(&batch, ferritedb::Durability::None)?;
                batch.clear();
            }
        }
        self.db.write_with(&batch, ferritedb::Durability::None)?;
        self.flush()
    }

    fn flush(&self) -> BenchResult<()> {
        Ok(self.db.flush()?)
    }
}
