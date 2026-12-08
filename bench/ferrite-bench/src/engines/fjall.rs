//! fjall adapter.
//!
//! Durability mapping: `Sync` -> `persist(PersistMode::SyncData)` after every
//! write. `Buffered` -> fjall's default, which hands each write to the OS
//! without syncing it.

use std::path::Path;

use fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode};

use super::KvEngine;
use crate::{BenchResult, Durability};

const LOAD_BATCH: usize = 10_000;

pub(super) struct FjallEngine {
    db: Database,
    items: Keyspace,
    sync: bool,
}

impl FjallEngine {
    pub(super) fn open(dir: &Path, durability: Durability) -> BenchResult<Self> {
        let db = Database::builder(dir.join("fjall")).open()?;
        let items = db.keyspace("bench", KeyspaceCreateOptions::default)?;
        Ok(FjallEngine {
            db,
            items,
            sync: durability == Durability::Sync,
        })
    }

    fn maybe_sync(&self) -> BenchResult<()> {
        if self.sync {
            self.db.persist(PersistMode::SyncData)?;
        }
        Ok(())
    }
}

impl KvEngine for FjallEngine {
    fn put(&self, key: &[u8], value: &[u8]) -> BenchResult<()> {
        self.items.insert(key, value)?;
        self.maybe_sync()
    }

    fn get(&self, key: &[u8]) -> BenchResult<Option<Vec<u8>>> {
        Ok(self.items.get(key)?.map(|v| v.to_vec()))
    }

    fn delete(&self, key: &[u8]) -> BenchResult<()> {
        self.items.remove(key)?;
        self.maybe_sync()
    }

    fn scan(&self, start: &[u8], limit: usize) -> BenchResult<usize> {
        let mut n = 0;
        for entry in self.items.range(start..).take(limit) {
            let (k, v) = entry.into_inner()?;
            std::hint::black_box((&k[..], &v[..]));
            n += 1;
        }
        Ok(n)
    }

    fn bulk_load(&self, items: &mut dyn Iterator<Item = (Vec<u8>, Vec<u8>)>) -> BenchResult<()> {
        loop {
            let mut batch = self.db.batch();
            let mut n = 0;
            for (k, v) in (&mut *items).take(LOAD_BATCH) {
                batch.insert(&self.items, k, v);
                n += 1;
            }
            if n == 0 {
                break;
            }
            batch.commit()?;
        }
        self.flush()
    }

    fn flush(&self) -> BenchResult<()> {
        self.db.persist(PersistMode::SyncAll)?;
        Ok(())
    }
}
