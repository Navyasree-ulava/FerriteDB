//! Least-recently-used eviction, ordered by a use counter.

use std::collections::{BTreeMap, HashMap};

use crate::CacheKey;

#[derive(Debug)]
struct Entry<V> {
    value: V,
    charge: usize,
    used_at: u64,
}

#[derive(Debug)]
pub(crate) struct Lru<V> {
    capacity: usize,
    used: usize,
    tick: u64,
    entries: HashMap<CacheKey, Entry<V>>,
    /// Last use to key; the first is the next to go.
    order: BTreeMap<u64, CacheKey>,
}

impl<V: Clone> Lru<V> {
    pub(crate) fn new(capacity: usize) -> Self {
        Lru {
            capacity,
            used: 0,
            tick: 0,
            entries: HashMap::new(),
            order: BTreeMap::new(),
        }
    }

    pub(crate) fn used(&self) -> usize {
        self.used
    }

    pub(crate) fn get(&mut self, key: CacheKey) -> Option<V> {
        let entry = self.entries.get_mut(&key)?;
        self.tick += 1;
        self.order.remove(&entry.used_at);
        self.order.insert(self.tick, key);
        entry.used_at = self.tick;
        Some(entry.value.clone())
    }

    pub(crate) fn insert(&mut self, key: CacheKey, value: V, charge: usize) {
        if charge > self.capacity || self.entries.contains_key(&key) {
            return;
        }
        while self.used + charge > self.capacity {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            if let Some(e) = self.entries.remove(&oldest) {
                self.used -= e.charge;
            }
        }
        self.tick += 1;
        self.order.insert(self.tick, key);
        self.used += charge;
        let used_at = self.tick;
        self.entries.insert(
            key,
            Entry {
                value,
                charge,
                used_at,
            },
        );
    }
}
