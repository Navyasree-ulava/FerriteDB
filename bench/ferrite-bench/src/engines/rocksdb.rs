//! RocksDB adapter (feature `rocksdb`).
//!
//! Durability mapping: `Sync` -> `WriteOptions::set_sync(true)` (WAL fsync
//! before acknowledging). `Buffered` -> `set_sync(false)` (WAL written to the
//! OS page cache, RocksDB's default).
//!
//! Options are RocksDB defaults plus LZ4 compression. Tuned configurations
//! (bloom filters, larger block cache, BlobDB for large values) are separate,
//! named configurations so results always say which one was used. BlobDB is
//! switched on with `--rocksdb-opt enable_blob_files=true min_blob_size=N`
//! (blob GC is then on too, unless `enable_blob_gc=false`); the settings are
//! recorded in the report as `rocksdb_opts`.
//!
//! `bloom_bits_per_key` and `block_cache_bytes` exist so a comparison can give
//! RocksDB the same filters and cache FerriteDB has by default (10 and 64 MiB);
//! RocksDB's own defaults have no bloom filter and a smaller cache.

use std::collections::BTreeMap;
use std::path::Path;

use rocksdb::{
    BlockBasedOptions, Cache, DB, Direction, IteratorMode, Options, WriteBatch, WriteOptions,
};

use super::KvEngine;
use crate::{BenchResult, Durability};

const LOAD_BATCH: usize = 10_000;

pub(super) struct RocksDbEngine {
    db: DB,
    write_opts: WriteOptions,
}

impl RocksDbEngine {
    /// `overrides` come from `parse_rocksdb_opts`, so values are valid.
    pub(super) fn open(
        dir: &Path,
        durability: Durability,
        overrides: &BTreeMap<String, String>,
    ) -> BenchResult<Self> {
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.set_compression_type(rocksdb::DBCompressionType::Lz4);
        let get = |key: &str| overrides.get(key).map(String::as_str);
        if get("enable_blob_files") == Some("true") {
            opts.set_enable_blob_files(true);
            // Without this BlobDB never reclaims old blob files.
            opts.set_enable_blob_gc(get("enable_blob_gc") != Some("false"));
        }
        if let Some(v) = get("min_blob_size") {
            opts.set_min_blob_size(v.parse()?);
        }
        if let Some(v) = get("blob_gc_age_cutoff") {
            opts.set_blob_gc_age_cutoff(v.parse()?);
        }
        let bloom = get("bloom_bits_per_key");
        let cache = get("block_cache_bytes");
        if bloom.is_some() || cache.is_some() {
            let mut table = BlockBasedOptions::default();
            if let Some(v) = bloom {
                let bits: f64 = v.parse()?;
                if bits > 0.0 {
                    table.set_bloom_filter(bits, false);
                }
            }
            if let Some(v) = cache {
                table.set_block_cache(&Cache::new_lru_cache(v.parse()?));
            }
            opts.set_block_based_table_factory(&table);
        }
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
