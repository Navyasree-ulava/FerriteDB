//! RocksDB adapter (feature `rocksdb`).
//!
//! Durability mapping: `Sync` -> `WriteOptions::set_sync(true)` (WAL fsync
//! before acknowledging). `Buffered` -> `set_sync(false)` (WAL written to the
//! OS page cache, RocksDB's default).
//!
//! Options are RocksDB defaults plus LZ4 compression. Tuned configurations
//! (bloom filters, larger block cache, BlobDB for large values) are separate,
//! named configurations so results always say which one was used.

use std::path::Path;

use rocksdb::{DB, Direction, IteratorMode, Options, WriteBatch, WriteOptions};

use super::KvEngine;
use crate::{BenchResult, Durability};

const LOAD_BATCH: usize = 10_000;

pub(super) struct RocksDbEngine {
    db: DB,
    write_opts: WriteOptions,
}

impl RocksDbEngine {
    pub(super) fn open(dir: &Path, durability: Durability) -> BenchResult<Self> {
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.set_compression_type(rocksdb::DBCompressionType::Lz4);
        let db = DB::open(&opts, dir.join("rocksdb"))?;
        let mut write_opts = WriteOptions::default();
        write_opts.set_sync(durability == Durability::Sync);
        Ok(RocksDbEngine { db, write_opts })
    }
}

impl KvEngine for RocksDbEngine {
    fn put(&self, key: &[u8], value: &[u8]) -> BenchResult<()> {
        Ok(self.db.put_opt(key, value, &self.write_opts)?)
    }

    fn get(&self, key: &[u8]) -> BenchResult<Option<Vec<u8>>> {
        Ok(self.db.get(key)?)
    }

    fn delete(&self, key: &[u8]) -> BenchResult<()> {
        Ok(self.db.delete_opt(key, &self.write_opts)?)
    }

    fn scan(&self, start: &[u8], limit: usize) -> BenchResult<usize> {
        let mut n = 0;
        for entry in self
            .db
            .iterator(IteratorMode::From(start, Direction::Forward))
            .take(limit)
        {
            let (k, v) = entry?;
            std::hint::black_box((&k[..], &v[..]));
            n += 1;
        }
        Ok(n)
    }

    fn bulk_load(&self, items: &mut dyn Iterator<Item = (Vec<u8>, Vec<u8>)>) -> BenchResult<()> {
        let mut no_sync = WriteOptions::default();
        no_sync.set_sync(false);
        loop {
            let mut batch = WriteBatch::default();
            for (k, v) in (&mut *items).take(LOAD_BATCH) {
                batch.put(k, v);
            }
            if batch.is_empty() {
                break;
            }
            self.db.write_opt(batch, &no_sync)?;
        }
        self.flush()
    }

    fn flush(&self) -> BenchResult<()> {
        // Flush memtables to SSTables and fsync the WAL.
        self.db.flush()?;
        self.db.flush_wal(true)?;
        Ok(())
    }
}
