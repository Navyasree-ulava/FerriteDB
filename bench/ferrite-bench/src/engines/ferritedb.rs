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

use std::collections::BTreeMap;
use std::path::Path;

use ferritedb::{CompressionType, Db, Options, WriteBatch};

use super::KvEngine;
use crate::report::EngineSnapshot;
use crate::{BenchResult, Durability};

const LOAD_BATCH: usize = 10_000;

/// Parses `--ferrite-opt key=value` arguments. Values are returned in
/// canonical form, so equal settings are recorded identically in reports.
pub fn parse_ferrite_opts(args: &[String]) -> BenchResult<BTreeMap<String, String>> {
    let mut opts = BTreeMap::new();
    for arg in args {
        let (key, value) = arg
            .split_once('=')
            .ok_or_else(|| format!("--ferrite-opt {arg:?}: expected key=value"))?;
        let value = set_option(&mut Options::default(), key, value)?;
        if opts.insert(key.to_owned(), value).is_some() {
            return Err(format!("--ferrite-opt {key} was given more than once").into());
        }
    }
    Ok(opts)
}

/// Applies one override to `options` and returns the value in canonical form.
fn set_option(options: &mut Options, key: &str, value: &str) -> BenchResult<String> {
    let bad = |want: &str| format!("--ferrite-opt {key}: expected {want}, got {value:?}");
    match key {
        "concurrent_memtable_writes" => {
            let v: bool = value.parse().map_err(|_| bad("true or false"))?;
            options.concurrent_memtable_writes = v;
            Ok(v.to_string())
        }
        "block_cache_bytes" => {
            let v: usize = value.parse().map_err(|_| bad("a number of bytes"))?;
            options.block_cache_bytes = v;
            Ok(v.to_string())
        }
        "write_buffer_size" => {
            let v: usize = value
                .parse()
                .ok()
                .filter(|&v| v > 0)
                .ok_or_else(|| bad("a positive number of bytes"))?;
            options.write_buffer_size = v;
            Ok(v.to_string())
        }
        "compression" => {
            options.compression = match value {
                "none" => CompressionType::None,
                "lz4" => CompressionType::Lz4,
                _ => return Err(bad("none or lz4").into()),
            };
            Ok(value.to_owned())
        }
        "blob_value_threshold" => {
            let v: usize = value
                .parse()
                .ok()
                .filter(|&v| v > 0)
                .ok_or_else(|| bad("a positive number of bytes"))?;
            options.blob_value_threshold = Some(v);
            Ok(v.to_string())
        }
        "blob_gc_age_cutoff" => {
            let v = parse_fraction(value).ok_or_else(|| bad("a number from 0 to 1"))?;
            options.blob_gc_age_cutoff = v;
            Ok(v.to_string())
        }
        "blob_gc_force_threshold" => {
            let v = parse_fraction(value).ok_or_else(|| bad("a number from 0 to 1"))?;
            options.blob_gc_force_threshold = v;
            Ok(v.to_string())
        }
        "delayed_write_rate" => {
            let v: u64 = value
                .parse()
                .ok()
                .filter(|&v| v > 0)
                .ok_or_else(|| bad("a positive number of bytes per second"))?;
            options.delayed_write_rate = v;
            Ok(v.to_string())
        }
        "soft_pending_compaction_bytes_limit" => {
            let v: u64 = value
                .parse()
                .ok()
                .filter(|&v| v > 0)
                .ok_or_else(|| bad("a positive number of bytes"))?;
            options.soft_pending_compaction_bytes_limit = v;
            Ok(v.to_string())
        }
        _ => Err(format!(
            "--ferrite-opt: unknown key {key:?}; expected concurrent_memtable_writes, \
             block_cache_bytes, write_buffer_size, compression, blob_value_threshold, \
             blob_gc_age_cutoff, blob_gc_force_threshold, delayed_write_rate or \
             soft_pending_compaction_bytes_limit"
        )
        .into()),
    }
}

/// A finite number in `0..=1` (what `Options::validate` accepts; see
/// `crates/ferrite-lsm/src/options.rs`).
fn parse_fraction(value: &str) -> Option<f64> {
    value
        .parse::<f64>()
        .ok()
        .filter(|v| v.is_finite() && (0.0..=1.0).contains(v))
}

pub(super) struct FerriteEngine {
    db: Db,
}

impl FerriteEngine {
    pub(super) fn open(
        dir: &Path,
        durability: Durability,
        overrides: &BTreeMap<String, String>,
    ) -> BenchResult<Self> {
        let mut options = Options::default();
        for (key, value) in overrides {
            set_option(&mut options, key, value)?;
        }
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
            write_groups: stats.write_groups,
            grouped_writers: stats.grouped_writers,
            concurrent_insert_groups: stats.concurrent_insert_groups,
            follower_wait_nanos: stats.follower_wait_nanos,
            leader_latch_wait_nanos: stats.leader_latch_wait_nanos,
            blob_files: stats.blob_files as u64,
            blob_bytes: stats.blob_bytes,
            blob_garbage_bytes: stats.blob_garbage_bytes,
            blob_bytes_written: stats.blob_bytes_written,
            blob_bytes_relocated: stats.blob_bytes_relocated,
        })
    }

    fn settle(&self) -> BenchResult<()> {
        Ok(self.db.wait_for_compactions()?)
    }

    fn flush(&self) -> BenchResult<()> {
        Ok(self.db.flush()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ferrite_opts_are_parsed_and_canonicalized() {
        let parse = |args: &[&str]| {
            let args: Vec<String> = args.iter().map(|a| (*a).to_owned()).collect();
            parse_ferrite_opts(&args).map_err(|e| e.to_string())
        };
        let opts = parse(&[
            "write_buffer_size=04096",
            "concurrent_memtable_writes=false",
            "block_cache_bytes=0",
            "compression=lz4",
            "blob_value_threshold=0512",
            "blob_gc_age_cutoff=0.5",
            "blob_gc_force_threshold=1",
            "delayed_write_rate=08388608",
            "soft_pending_compaction_bytes_limit=1073741824",
        ])
        .unwrap();
        let mut options = Options::default();
        for (key, value) in &opts {
            set_option(&mut options, key, value).unwrap();
        }
        assert_eq!(options.write_buffer_size, 4096);
        assert_eq!(opts["write_buffer_size"], "4096");
        assert!(!options.concurrent_memtable_writes);
        assert_eq!(options.block_cache_bytes, 0);
        assert_eq!(options.compression, CompressionType::Lz4);
        assert_eq!(options.blob_value_threshold, Some(512));
        assert_eq!(opts["blob_value_threshold"], "512");
        assert_eq!(options.blob_gc_age_cutoff, 0.5);
        assert_eq!(options.blob_gc_force_threshold, 1.0);
        assert_eq!(options.delayed_write_rate, 8 << 20);
        assert_eq!(opts["delayed_write_rate"], "8388608");
        assert_eq!(options.soft_pending_compaction_bytes_limit, 1 << 30);

        for (args, message) in [
            (vec!["nope=1"], "unknown key"),
            (vec!["block_cache_bytes"], "expected key=value"),
            (vec!["block_cache_bytes=lots"], "a number of bytes"),
            (vec!["write_buffer_size=0"], "a positive number"),
            (vec!["concurrent_memtable_writes=1"], "true or false"),
            (vec!["compression=zstd"], "none or lz4"),
            (vec!["blob_value_threshold=0"], "a positive number"),
            (vec!["blob_value_threshold=big"], "a positive number"),
            (vec!["blob_gc_age_cutoff=1.5"], "a number from 0 to 1"),
            (vec!["blob_gc_force_threshold=nan"], "a number from 0 to 1"),
            (vec!["delayed_write_rate=0"], "a positive number"),
            (
                vec!["soft_pending_compaction_bytes_limit=-1"],
                "a positive number",
            ),
            (
                vec!["block_cache_bytes=1", "block_cache_bytes=2"],
                "more than once",
            ),
        ] {
            let e = parse(&args).unwrap_err();
            assert!(e.contains(message), "{args:?}: {e}");
        }
    }

    #[test]
    fn a_conflicting_commit_is_counted_and_retried() {
        let dir = tempfile::tempdir().unwrap();
        let engine =
            FerriteEngine::open(dir.path(), Durability::Buffered, &BTreeMap::new()).unwrap();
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
