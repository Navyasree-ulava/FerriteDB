use crate::{Cache, CacheKey, Policy};

const POLICIES: [Policy; 2] = [Policy::Lru, Policy::S3Fifo];

fn key(n: u64) -> CacheKey {
    CacheKey {
        file_number: n / 1000,
        block_offset: (n % 1000) * 4096,
    }
}

/// Deterministic pseudo-random numbers (SplitMix64).
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

#[test]
fn stores_values_and_counts_lookups() {
    for policy in POLICIES {
        let cache = Cache::with_shards(100, policy, 1);
        assert_eq!(cache.get(key(1)), None);
        cache.insert(key(1), "a", 10);
        cache.insert(key(1), "b", 10);
        assert_eq!(cache.get(key(1)), Some("a"), "{policy:?}");
        assert_eq!(cache.used_bytes(), 10);
        cache.insert(key(2), "huge", 101);
        assert_eq!(cache.get(key(2)), None, "larger than the cache");
        assert_eq!(cache.hits_and_misses(), (1, 2));
        let empty = Cache::new(0, policy);
        empty.insert(key(1), "a", 1);
        assert_eq!(empty.get(key(1)), None);
    }
}

#[test]
fn never_exceeds_its_capacity() {
    for policy in POLICIES {
        let cache = Cache::with_shards(1000, policy, 1);
        let mut rng = Rng(1);
        for _ in 0..100_000 {
            let k = key(rng.next() % 500);
            if cache.get(k).is_none() {
                // The charge depends only on the key, as for real blocks.
                cache.insert(k, (), 1 + (k.block_offset / 4096 % 97) as usize);
            }
            assert!(cache.used_bytes() <= 1000, "{policy:?}");
        }
        assert!(cache.used_bytes() > 800, "{policy:?}: should stay full");
    }
}

#[test]
fn survives_concurrent_use() {
    for policy in POLICIES {
        let cache = Cache::new(64 * 1024, policy);
        std::thread::scope(|s| {
            for t in 0..8 {
                let cache = &cache;
                s.spawn(move || {
                    let mut rng = Rng(t);
                    for _ in 0..20_000 {
                        let n = rng.next() % 300;
                        match cache.get(key(n)) {
                            Some(v) => assert_eq!(v, n, "{policy:?}: wrong value"),
                            None => cache.insert(key(n), n, 512),
                        }
                    }
                });
            }
        });
        assert!(cache.used_bytes() <= 64 * 1024);
        let (hits, misses) = cache.hits_and_misses();
        assert_eq!(hits + misses, 160_000);
    }
}

/// Zipfian (theta 0.99) block numbers, by binary search of the cumulative
/// distribution.
struct Zipf {
    cumulative: Vec<f64>,
}

impl Zipf {
    fn new(n: u64) -> Self {
        let mut total = 0.0;
        let cumulative = (1..=n)
            .map(|rank| {
                total += 1.0 / (rank as f64).powf(0.99);
                total
            })
            .collect();
        Zipf { cumulative }
    }

    fn sample(&self, rng: &mut Rng) -> u64 {
        let total = self.cumulative[self.cumulative.len() - 1];
        let target = (rng.next() as f64 / u64::MAX as f64) * total;
        self.cumulative.partition_point(|&c| c < target) as u64
    }
}

fn hit_rate(policy: Policy, capacity: usize, trace: &[u64]) -> f64 {
    let cache = Cache::with_shards(capacity, policy, 1);
    for &n in trace {
        if cache.get(key(n)).is_none() {
            cache.insert(key(n), (), 1);
        }
    }
    let (hits, misses) = cache.hits_and_misses();
    hits as f64 / (hits + misses) as f64
}

/// The comparison that decides which policy the engine uses. Run with
/// `cargo test -p ferrite-cache --release compare -- --nocapture`.
#[test]
fn compare_policies_on_zipfian_and_scan_traces() {
    // Unoptimized builds use a tenth of the size to keep `cargo test` quick.
    const SCALE: u64 = if cfg!(debug_assertions) { 1 } else { 10 };
    const BLOCKS: u64 = 10_000 * SCALE;
    const ACCESSES: usize = 100_000 * SCALE as usize;
    let zipf = Zipf::new(BLOCKS);
    let mut rng = Rng(7);
    let point: Vec<u64> = (0..ACCESSES).map(|_| zipf.sample(&mut rng)).collect();
    // The same point reads, interrupted by long scans of blocks that are
    // never asked for again.
    let mut mixed = Vec::new();
    let mut cold = BLOCKS;
    for chunk in point.chunks(5_000 * SCALE as usize) {
        mixed.extend_from_slice(chunk);
        mixed.extend(cold..cold + 2_000 * SCALE);
        cold += 2_000 * SCALE;
    }
    for (name, trace) in [("zipfian", &point), ("zipfian+scans", &mixed)] {
        for percent in [1, 5, 10, 20] {
            let capacity = (BLOCKS * percent / 100) as usize;
            let lru = hit_rate(Policy::Lru, capacity, trace);
            let s3 = hit_rate(Policy::S3Fifo, capacity, trace);
            eprintln!("{name:<14} cache {percent:>2}%: lru {lru:.4}  s3fifo {s3:.4}");
            assert!(s3 > lru, "{name} at {percent}%: s3fifo {s3} vs lru {lru}");
        }
    }
}
