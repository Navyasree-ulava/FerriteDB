//! In-memory reference "engine".
//!
//! Useful as an upper bound on what the harness itself can drive and as a
//! sanity check of the harness's correctness. It is not durable and must
//! never appear in published comparisons as if it were a database.

use std::collections::BTreeMap;
use std::sync::RwLock;

use super::KvEngine;
use crate::BenchResult;

#[derive(Debug, Default)]
pub(super) struct BTreeMapEngine {
    map: RwLock<BTreeMap<Vec<u8>, Vec<u8>>>,
}

impl BTreeMapEngine {
    fn read(&self) -> std::sync::RwLockReadGuard<'_, BTreeMap<Vec<u8>, Vec<u8>>> {
        self.map.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, BTreeMap<Vec<u8>, Vec<u8>>> {
        self.map.write().unwrap_or_else(|e| e.into_inner())
    }
}

impl KvEngine for BTreeMapEngine {
    fn put(&self, key: &[u8], value: &[u8]) -> BenchResult<()> {
        self.write().insert(key.to_vec(), value.to_vec());
        Ok(())
    }

    fn get(&self, key: &[u8]) -> BenchResult<Option<Vec<u8>>> {
        Ok(self.read().get(key).cloned())
    }

    fn delete(&self, key: &[u8]) -> BenchResult<()> {
        self.write().remove(key);
        Ok(())
    }

    fn scan(&self, start: &[u8], limit: usize) -> BenchResult<usize> {
        let map = self.read();
        let mut n = 0;
        for (k, v) in map.range(start.to_vec()..).take(limit) {
            std::hint::black_box((k, v));
            n += 1;
        }
        Ok(n)
    }

    fn flush(&self) -> BenchResult<()> {
        Ok(())
    }
}
