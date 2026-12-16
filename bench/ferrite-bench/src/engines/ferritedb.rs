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
use crate::report::EngineSnapshot;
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

/// One transactional read-modify-write, retried until it commits.
/// `before_commit` runs in every attempt; tests use it to cause conflicts.
fn rmw_txn(
    db: &Db,
    key: &[u8],
    value: &[u8],
    mut before_commit: impl FnMut(),
) -> BenchResult<(bool, u64)> {
    let mut aborts = 0;
    loop {
        let mut txn = db.transaction();
        let found = txn.get_for_update(key)?.is_some();
        txn.put(key, value);
        before_commit();
        match txn.commit() {
            Ok(()) => return Ok((found, aborts)),
            Err(e) if e.is_conflict() => aborts += 1,
            Err(e) => return Err(e.into()),
        }
    }
}

impl KvEngine for FerriteEngine {
    fn read_modify_write_txn(&self, key: &[u8], value: &[u8]) -> BenchResult<(bool, u64)> {
        rmw_txn(&self.db, key, value, || {})
    }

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

    fn stats_snapshot(&self) -> Option<EngineSnapshot> {
        let stats = self.db.stats();
        let (hits, misses) = self.db.block_cache_hits_and_misses();
        let levels = &stats.levels;
        Some(EngineSnapshot {
            block_cache_hits: hits,
            block_cache_misses: misses,
            files: levels.iter().map(|l| l.files).collect(),
            bytes_compacted: levels.iter().map(|l| l.bytes_compacted).collect(),
            tables_searched: levels.iter().map(|l| l.tables_searched).collect(),
            filter_skips: levels.iter().map(|l| l.filter_skips).collect(),
            stall_micros: stats.stall_micros,
            slowdowns: stats.slowdowns,
            stops: stats.stops,
        })
    }

    fn flush(&self) -> BenchResult<()> {
        Ok(self.db.flush()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_conflicting_commit_is_counted_and_retried() {
        let dir = tempfile::tempdir().unwrap();
        let engine = FerriteEngine::open(dir.path(), Durability::Buffered).unwrap();
        let db = &engine.db;
        db.put(b"k", b"old").unwrap();
        let mut attempts = 0;
        let result = rmw_txn(db, b"k", b"mine", || {
            attempts += 1;
            if attempts <= 2 {
                db.put(b"k", b"theirs").unwrap();
            }
        });
        assert_eq!(result.unwrap(), (true, 2));
        assert_eq!(attempts, 3);
        assert_eq!(db.get(b"k").unwrap().as_deref(), Some(&b"mine"[..]));
    }
}
