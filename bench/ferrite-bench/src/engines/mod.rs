//! Engine adapters.
//!
//! Each adapter maps the harness's [`KvEngine`] operations and
//! [`Durability`] onto one engine's native API. Adapters should be thin:
//! they must not add caching, batching or other work that would make the
//! engine look faster or slower than its normal API.

use std::collections::BTreeMap;
use std::path::Path;

use crate::report::EngineSnapshot;
use crate::{BenchResult, Durability};

mod btreemap;
mod ferritedb;
pub use self::ferritedb::parse_ferrite_opts;
#[cfg(feature = "fjall")]
mod fjall;
#[cfg(feature = "lmdb")]
mod lmdb;
#[cfg(feature = "redb")]
mod redb;
#[cfg(feature = "rocksdb")]
mod rocksdb;
#[cfg(feature = "sled")]
mod sled;

/// The operations every benchmarked engine supports.
pub trait KvEngine: Send + Sync {
    /// Inserts or replaces a key, honoring the durability chosen at open.
    fn put(&self, key: &[u8], value: &[u8]) -> BenchResult<()>;
    /// Reads a key.
    fn get(&self, key: &[u8]) -> BenchResult<Option<Vec<u8>>>;
    /// Removes a key.
    fn delete(&self, key: &[u8]) -> BenchResult<()>;
    /// Visits up to `limit` entries with key >= `start`, in key order,
    /// touching every key and value byte. Returns the number visited.
    fn scan(&self, start: &[u8], limit: usize) -> BenchResult<usize>;
    /// Untimed bulk load used to prepare read workloads. Adapters may use
    /// large batches and skip per-write syncs, but must end durable.
    fn bulk_load(&self, items: &mut dyn Iterator<Item = (Vec<u8>, Vec<u8>)>) -> BenchResult<()> {
        for (k, v) in items {
            self.put(&k, &v)?;
        }
        self.flush()
    }
    /// Reads `key` and replaces it with `value` in one transaction, retrying
    /// until it commits. Returns whether the key existed and how many
    /// attempts were aborted by a conflict.
    fn read_modify_write_txn(&self, _key: &[u8], _value: &[u8]) -> BenchResult<(bool, u64)> {
        Err("this engine adapter does not support transactions".into())
    }
    /// The engine's internal counters now, if it exposes any. Never called
    /// inside the timed window.
    fn stats_snapshot(&self) -> Option<EngineSnapshot> {
        None
    }
    /// Waits until background work caused by earlier writes has finished.
    /// Called between the preload and the timed phase with `--settle`.
    fn settle(&self) -> BenchResult<()> {
        Ok(())
    }
    /// Makes all previous writes durable.
    fn flush(&self) -> BenchResult<()>;
}

/// Static description of an available engine.
#[derive(Debug, Clone, Copy)]
pub struct EngineInfo {
    /// Name used on the command line.
    pub name: &'static str,
    /// One-line description, including the storage design.
    pub description: &'static str,
}

/// Engines compiled into this binary (depends on cargo features).
pub fn available() -> Vec<EngineInfo> {
    let mut v = vec![EngineInfo {
        name: "btreemap",
        description: "in-memory BTreeMap behind a RwLock; validates the harness, not an engine",
    }];
    v.push(EngineInfo {
        name: "ferritedb",
        description: "FerriteDB: LSM, leveled compaction, bloom filters, block cache",
    });
    #[cfg(feature = "fjall")]
    v.push(EngineInfo {
        name: "fjall",
        description: "fjall 3: LSM, pure Rust",
    });
    #[cfg(feature = "lmdb")]
    v.push(EngineInfo {
        name: "lmdb",
        description: "LMDB via heed 0.23: copy-on-write B+tree, C",
    });
    #[cfg(feature = "redb")]
    v.push(EngineInfo {
        name: "redb",
        description: "redb 5: copy-on-write B+tree, pure Rust",
    });
    #[cfg(feature = "sled")]
    v.push(EngineInfo {
        name: "sled",
        description: "sled 0.34: lock-free B-link tree, pure Rust",
    });
    #[cfg(feature = "rocksdb")]
    v.push(EngineInfo {
        name: "rocksdb",
        description: "RocksDB via rust-rocksdb 0.25: LSM, C++",
    });
    v
}

/// Opens engine `name` with its data in `dir` (an empty directory).
pub fn open(name: &str, dir: &Path, durability: Durability) -> BenchResult<Box<dyn KvEngine>> {
    open_with(name, dir, durability, &BTreeMap::new())
}

/// Like [`open`], with FerriteDB option overrides (see
/// [`parse_ferrite_opts`]). Other engines reject a non-empty map.
pub fn open_with(
    name: &str,
    dir: &Path,
    durability: Durability,
    ferrite_opts: &BTreeMap<String, String>,
) -> BenchResult<Box<dyn KvEngine>> {
    if name != "ferritedb" && !ferrite_opts.is_empty() {
        return Err(format!(
            "--ferrite-opt is only supported by the ferritedb engine, not {name:?}"
        )
        .into());
    }
    // `dir` is unused when only in-memory engines are compiled in.
    let _ = (dir, durability);
    match name {
        "btreemap" => Ok(Box::new(btreemap::BTreeMapEngine::default())),
        "ferritedb" => Ok(Box::new(ferritedb::FerriteEngine::open(
            dir,
            durability,
            ferrite_opts,
        )?)),
        #[cfg(feature = "fjall")]
        "fjall" => Ok(Box::new(fjall::FjallEngine::open(dir, durability)?)),
        #[cfg(feature = "lmdb")]
        "lmdb" => Ok(Box::new(lmdb::LmdbEngine::open(dir, durability)?)),
        #[cfg(feature = "redb")]
        "redb" => Ok(Box::new(redb::RedbEngine::open(dir, durability)?)),
        #[cfg(feature = "sled")]
        "sled" => Ok(Box::new(sled::SledEngine::open(dir, durability)?)),
        #[cfg(feature = "rocksdb")]
        "rocksdb" => Ok(Box::new(rocksdb::RocksDbEngine::open(dir, durability)?)),
        other => {
            let names: Vec<_> = available().iter().map(|e| e.name).collect();
            Err(format!("unknown or not compiled-in engine {other:?}; available: {names:?}").into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Shared conformance check: every adapter must behave like a map.
    pub(crate) fn conformance(engine: &dyn KvEngine) {
        assert_eq!(engine.get(b"missing").unwrap(), None);
        engine.put(b"b", b"2").unwrap();
        engine.put(b"a", b"1").unwrap();
        engine.put(b"c", b"3").unwrap();
        engine.put(b"b", b"22").unwrap();
        assert_eq!(engine.get(b"b").unwrap().as_deref(), Some(&b"22"[..]));
        assert_eq!(engine.scan(b"a", 10).unwrap(), 3);
        assert_eq!(engine.scan(b"b", 1).unwrap(), 1);
        engine.delete(b"b").unwrap();
        assert_eq!(engine.get(b"b").unwrap(), None);
        assert_eq!(engine.scan(b"", 10).unwrap(), 2);
        let mut items = (0..100u32).map(|i| (format!("k{i:03}").into_bytes(), vec![1u8; 8]));
        engine.bulk_load(&mut items).unwrap();
        assert_eq!(engine.get(b"k042").unwrap().as_deref(), Some(&[1u8; 8][..]));
        engine.flush().unwrap();
    }

    #[test]
    fn every_compiled_engine_conforms() {
        for info in available() {
            let dir = tempfile::tempdir().unwrap();
            let engine = open(info.name, dir.path(), Durability::Buffered).unwrap();
            conformance(engine.as_ref());
        }
    }

    #[test]
    fn unknown_engine_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        assert!(open("nope", dir.path(), Durability::Sync).is_err());
    }
}
