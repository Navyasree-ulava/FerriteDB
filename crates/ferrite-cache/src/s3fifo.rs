//! S3-FIFO eviction. A hit only bumps a small counter; entries move between
//! queues at eviction time.

use std::collections::{HashMap, VecDeque};

use crate::CacheKey;

/// Share of the capacity given to the probationary queue.
const SMALL_PERCENT: usize = 10;
const MAX_FREQUENCY: u8 = 3;
/// The ghost queue remembers at least this many keys.
const MIN_GHOSTS: usize = 16;

#[derive(Debug)]
struct Entry<V> {
    value: V,
    charge: usize,
    frequency: u8,
}

#[derive(Debug)]
pub(crate) struct S3Fifo<V> {
    capacity: usize,
    small_target: usize,
    small_used: usize,
    main_used: usize,
    entries: HashMap<CacheKey, Entry<V>>,
    small: VecDeque<CacheKey>,
    main: VecDeque<CacheKey>,
    /// Keys recently evicted from `small`, with the number of the eviction
    /// that put each there, which tells stale queue slots apart.
    ghosts: HashMap<CacheKey, u64>,
    ghost_order: VecDeque<(CacheKey, u64)>,
    evictions: u64,
}

impl<V: Clone> S3Fifo<V> {
    pub(crate) fn new(capacity: usize) -> Self {
        S3Fifo {
            capacity,
            small_target: capacity * SMALL_PERCENT / 100,
            small_used: 0,
            main_used: 0,
            entries: HashMap::new(),
            small: VecDeque::new(),
            main: VecDeque::new(),
            ghosts: HashMap::new(),
            ghost_order: VecDeque::new(),
            evictions: 0,
        }
    }

    pub(crate) fn used(&self) -> usize {
        self.small_used + self.main_used
    }

    pub(crate) fn get(&mut self, key: CacheKey) -> Option<V> {
        let entry = self.entries.get_mut(&key)?;
        entry.frequency = (entry.frequency + 1).min(MAX_FREQUENCY);
        Some(entry.value.clone())
    }

    pub(crate) fn insert(&mut self, key: CacheKey, value: V, charge: usize) {
        if charge > self.capacity || self.entries.contains_key(&key) {
            return;
        }
        while self.used() + charge > self.capacity {
            if self.small_used > self.small_target || self.main.is_empty() {
                self.evict_small();
            } else {
                self.evict_main();
            }
        }
        // A key seen recently has proved itself and skips probation.
        if self.ghosts.remove(&key).is_some() {
            self.main.push_back(key);
            self.main_used += charge;
        } else {
            self.small.push_back(key);
            self.small_used += charge;
        }
        let frequency = 0;
        self.entries.insert(
            key,
            Entry {
                value,
                charge,
                frequency,
            },
        );
    }

    fn evict_small(&mut self) {
        let Some(key) = self.small.pop_front() else {
            return;
        };
        let entry = self.entries.get_mut(&key).expect("queued keys are cached");
        self.small_used -= entry.charge;
        if entry.frequency > 0 {
            entry.frequency = 0;
            self.main_used += entry.charge;
            self.main.push_back(key);
        } else {
            self.entries.remove(&key);
            self.remember(key);
        }
    }

    fn evict_main(&mut self) {
        let Some(key) = self.main.pop_front() else {
            return;
        };
        let entry = self.entries.get_mut(&key).expect("queued keys are cached");
        if entry.frequency > 0 {
            entry.frequency -= 1;
            self.main.push_back(key);
        } else {
            self.main_used -= entry.charge;
            self.entries.remove(&key);
        }
    }

    fn remember(&mut self, key: CacheKey) {
        self.evictions += 1;
        self.ghosts.insert(key, self.evictions);
        self.ghost_order.push_back((key, self.evictions));
        let limit = self.entries.len().max(MIN_GHOSTS);
        while self.ghost_order.len() > limit {
            if let Some((old, eviction)) = self.ghost_order.pop_front()
                && self.ghosts.get(&old) == Some(&eviction)
            {
                self.ghosts.remove(&old);
            }
        }
    }
}
