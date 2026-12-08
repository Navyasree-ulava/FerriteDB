//! LMDB adapter (via heed).
//!
//! Durability mapping: `Sync` -> LMDB's default, which syncs every commit.
//! `Buffered` -> `MDB_NOSYNC`: commits are not synced, so a power failure can
//! corrupt the database, not just lose recent writes.
//!
//! LMDB needs a fixed maximum map size up front; see `MAP_SIZE`.

use std::ops::Bound;
use std::path::Path;

use heed::types::Bytes;
use heed::{CommitOrAbort, Database, Env, EnvFlags, EnvOpenOptions};

use super::KvEngine;
use crate::{BenchResult, Durability};

const MAP_SIZE: usize = 4 << 30;
const LOAD_BATCH: usize = 10_000;

pub(super) struct LmdbEngine {
    env: Env,
    db: Database<'static, Bytes, Bytes>,
}

impl LmdbEngine {
    pub(super) fn open(dir: &Path, durability: Durability) -> BenchResult<Self> {
        let mut options = EnvOpenOptions::new();
        options.map_size(MAP_SIZE);
        if durability == Durability::Buffered {
            // SAFETY: NO_SYNC only weakens durability after a power failure;
            // it does not affect memory safety while the process runs.
            unsafe { options.flags(EnvFlags::NO_SYNC) };
        }
        // SAFETY: the directory is private to this run, so no other process
        // or environment maps the file while it is open.
        let env = unsafe { options.open(dir)? };
        let db = env
            .create_databases_and_commit(env.write_txn()?, |opener, txn| {
                opener
                    .create_database::<Bytes, Bytes>(txn, None)
                    .map(CommitOrAbort::<_, ()>::Commit)
            })?
            .unwrap_commit();
        Ok(LmdbEngine { env, db })
    }
}

impl KvEngine for LmdbEngine {
    fn put(&self, key: &[u8], value: &[u8]) -> BenchResult<()> {
        let mut txn = self.env.write_txn()?;
        self.db.put(&mut txn, key, value)?;
        txn.commit()?;
        Ok(())
    }

    fn get(&self, key: &[u8]) -> BenchResult<Option<Vec<u8>>> {
        let txn = self.env.read_txn()?;
        Ok(self.db.get(&txn, key)?.map(<[u8]>::to_vec))
    }

    fn delete(&self, key: &[u8]) -> BenchResult<()> {
        let mut txn = self.env.write_txn()?;
        self.db.delete(&mut txn, key)?;
        txn.commit()?;
        Ok(())
    }

    fn scan(&self, start: &[u8], limit: usize) -> BenchResult<usize> {
        let txn = self.env.read_txn()?;
        // LMDB rejects zero-length keys, including as a range bound.
        let from = if start.is_empty() {
            Bound::Unbounded
        } else {
            Bound::Included(start)
        };
        let mut n = 0;
        for entry in self.db.range(&txn, &(from, Bound::Unbounded))?.take(limit) {
            std::hint::black_box(entry?);
            n += 1;
        }
        Ok(n)
    }

    fn bulk_load(&self, items: &mut dyn Iterator<Item = (Vec<u8>, Vec<u8>)>) -> BenchResult<()> {
        loop {
            let mut txn = self.env.write_txn()?;
            let mut n = 0;
            for (k, v) in (&mut *items).take(LOAD_BATCH) {
                self.db.put(&mut txn, &k, &v)?;
                n += 1;
            }
            txn.commit()?;
            if n == 0 {
                break;
            }
        }
        self.flush()
    }

    fn flush(&self) -> BenchResult<()> {
        self.env.force_sync()?;
        Ok(())
    }
}
