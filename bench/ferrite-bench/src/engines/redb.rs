//! redb adapter.
//!
//! Durability mapping: `Sync` -> `Durability::Immediate` (redb's default:
//! durable when `commit` returns). `Buffered` -> `Durability::None` (commit
//! is visible but not persisted until a later immediate commit).
//!
//! Each `put`/`delete` is its own write transaction, because that is what a
//! single acknowledged write costs in redb. Batched-write workloads, where
//! redb amortizes commits, are a separate benchmark (Phase 1+).

use std::path::Path;

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};

use super::KvEngine;
use crate::{BenchResult, Durability};

const TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("bench");

type BenchTable<'txn> = redb::Table<'txn, &'static [u8], &'static [u8]>;
const LOAD_BATCH: usize = 10_000;

pub(super) struct RedbEngine {
    db: Database,
    durability: redb::Durability,
}

impl RedbEngine {
    pub(super) fn open(dir: &Path, durability: Durability) -> BenchResult<Self> {
        let db = Database::create(dir.join("bench.redb"))?;
        // Create the table up front so read transactions can open it.
        let txn = db.begin_write()?;
        drop(txn.open_table(TABLE)?);
        txn.commit()?;
        let durability = match durability {
            Durability::Sync => redb::Durability::Immediate,
            Durability::Buffered => redb::Durability::None,
        };
        Ok(RedbEngine { db, durability })
    }

    fn write(&self, f: impl FnOnce(&mut BenchTable<'_>) -> BenchResult<()>) -> BenchResult<()> {
        let mut txn = self.db.begin_write()?;
        txn.set_durability(self.durability)?;
        {
            let mut table = txn.open_table(TABLE)?;
            f(&mut table)?;
        }
        txn.commit()?;
        Ok(())
    }
}

impl KvEngine for RedbEngine {
    fn put(&self, key: &[u8], value: &[u8]) -> BenchResult<()> {
        self.write(|t| {
            t.insert(key, value)?;
            Ok(())
        })
    }

    fn get(&self, key: &[u8]) -> BenchResult<Option<Vec<u8>>> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(TABLE)?;
        Ok(table.get(key)?.map(|v| v.value().to_vec()))
    }

    fn delete(&self, key: &[u8]) -> BenchResult<()> {
        self.write(|t| {
            t.remove(key)?;
            Ok(())
        })
    }

    fn scan(&self, start: &[u8], limit: usize) -> BenchResult<usize> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(TABLE)?;
        let mut n = 0;
        for entry in table.range::<&[u8]>(start..)?.take(limit) {
            let (k, v) = entry?;
            std::hint::black_box((k.value(), v.value()));
            n += 1;
        }
        Ok(n)
    }

    fn bulk_load(&self, items: &mut dyn Iterator<Item = (Vec<u8>, Vec<u8>)>) -> BenchResult<()> {
        loop {
            let chunk: Vec<_> = items.by_ref().take(LOAD_BATCH).collect();
            if chunk.is_empty() {
                break;
            }
            let mut txn = self.db.begin_write()?;
            txn.set_durability(redb::Durability::None)?;
            {
                let mut table = txn.open_table(TABLE)?;
                for (k, v) in &chunk {
                    table.insert(k.as_slice(), v.as_slice())?;
                }
            }
            txn.commit()?;
        }
        self.flush()
    }

    fn flush(&self) -> BenchResult<()> {
        // An empty immediate commit persists all earlier non-durable commits.
        let mut txn = self.db.begin_write()?;
        txn.set_durability(redb::Durability::Immediate)?;
        txn.commit()?;
        Ok(())
    }
}
